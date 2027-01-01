#include "src/simulation/fake_file.h"

#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/runtime/directory_cursor_internal.h"
#include "src/runtime/file_error_internal.h"
#include "src/simulation/storage_fault_key.h"
#include "src/simulation/virtual_shard.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/task.hh>
#include <seastar/util/defer.hh>

#include <sys/stat.h>
#include <sys/uio.h>

#include <algorithm>
#include <bit>
#include <coroutine>
#include <cstring>
#include <exception>
#include <functional>
#include <limits>
#include <ranges>
#include <set>
#include <stdexcept>
#include <system_error>

namespace kwaque::simulation {

namespace {

constexpr invariant_id fake_dma_buffer_invariant{"KQ-FAKE-DMA-BUFFER"};
constexpr invariant_id fake_directory_transaction_invariant{
  "KQ-FAKE-DIRECTORY-TRANSACTION"};
constexpr invariant_id fake_storage_transaction_invariant{
  "KQ-FAKE-STORAGE-TRANSACTION"};
constexpr invariant_id fake_storage_drained_invariant{
  "KQ-FAKE-STORAGE-DRAINED"};
[[nodiscard]] runtime::operation_error file_error(errc code) noexcept {
    return runtime::operation_error{code, runtime::operation_kind::file};
}

template<typename T>
T native_value(runtime::result<T> result) {
    if (!result) {
        const auto& original = result.error();
        // Preserve the existing raw cancellation contract for native probes.
        if (original.code() == errc::aborted && original.context_size() == 0)
            throw std::system_error(
              std::make_error_code(std::errc::operation_canceled));
        if (
          original.operation() == runtime::operation_kind::file
          && original.code() != errc::queue_full) {
            for (std::size_t index = 0; index < original.context_size();
                 ++index)
                if (
                  original.context_at(index)->key
                  == runtime::operation_context_key::detail)
                    throw runtime::detail::file_operation_exception{original};
        }
        // Transport a broad result without inventing a device errno.
        auto code = original.code();
        switch (code) {
        case errc::not_found:
        case errc::already_exists:
        case errc::permission_denied:
        case errc::directory_not_empty:
        case errc::aborted:
        case errc::resource_exhausted:
        case errc::out_of_range:
        case errc::invalid_argument:
        case errc::is_a_directory:
        case errc::not_a_directory:
            break;
        case errc::queue_full:
            code = errc::resource_exhausted;
            break;
        default:
            code = errc::io_failure;
            break;
        }
        runtime::operation_error transported{
          code, runtime::operation_kind::file};
        for (std::size_t index = 0; index < original.context_size(); ++index) {
            const auto field = *original.context_at(index);
            // A foreign domain's detail is not a file-failure cause.
            if (
              original.operation() != runtime::operation_kind::file
              && field.key == runtime::operation_context_key::detail)
                continue;
            static_cast<void>(transported.add_context(field.key, field.value));
        }
        throw runtime::detail::file_operation_exception{std::move(transported)};
    }
    return std::move(*result);
}

[[nodiscard]] bool has_component_prefix(
  const std::vector<std::string>& value,
  const std::vector<std::string>& prefix) noexcept {
    return value.size() >= prefix.size()
           && std::equal(prefix.begin(), prefix.end(), value.begin());
}

[[nodiscard]] std::uint64_t page_count(std::uint64_t size) noexcept {
    return size / fake_file_page_bytes
           + static_cast<std::uint64_t>(size % fake_file_page_bytes != 0);
}

} // namespace

struct fake_file_system::crash_state final {
    struct page_change final {
        fake_object_id object;
        std::uint64_t index;
        page_pointer replacement;
        bool inserted{false};
    };
    struct file_change final {
        fake_object_id object;
        std::uint64_t size;
    };
    struct name_change final {
        fake_object_id parent;
        std::string name;
        std::optional<fake_object_id> before;
        std::optional<fake_object_id> visible;
        std::optional<fake_object_id> chosen;
        bool inserted{false};
    };
    // A write the device was taking when it crashed, with the bytes it lays.
    struct in_flight_write final {
        fake_object_id object;
        std::uint64_t position;
        seastar::temporary_buffer<char> bytes;
    };
    explicit crash_state(fake_operation_id operation, std::uint64_t next_epoch)
      : active(operation)
      , epoch(next_epoch) {}
    fake_operation_id active;
    std::uint64_t epoch;
    std::uint64_t step{0}, work{0}, scratch{0};
    bool committed{false};
    scheduler::event_id_reservation work_ids;
    scheduler::event_slot_reservation work_slot;
    event_trace::reservation work_trace, selection_trace, applied_trace;
    std::optional<runtime::operation_error> failure;
    std::exception_ptr exception;
    seastar::chunked_vector<page_change> pages;
    seastar::chunked_vector<file_change> files;
    seastar::chunked_vector<name_change> names;
    seastar::chunked_vector<in_flight_write> in_flight;
    // Clean files a write in flight reaches, marked dirty to be visited.
    seastar::chunked_vector<std::uint64_t> marked;
    std::
      map<std::pair<std::uint64_t, std::string>, std::optional<fake_object_id>>
        overrides;
    std::set<std::uint64_t> required;
    std::set<std::uint64_t> empty_dependencies;
    std::set<std::pair<std::uint64_t, std::string>> required_names;
    void charge(std::uint64_t bytes, std::uint64_t maximum) {
        if (bytes > maximum - scratch)
            throw runtime::detail::file_operation_exception{
              file_error(errc::resource_exhausted)};
        scratch += bytes;
    }
};

// A bounded CPU continuation owned by the crash future. After a sticky trace
// failure only cleanup runs.
struct fake_file_system::crash_pause final {
    fake_file_system& owner;
    bool await_ready() const noexcept { return false; }
    template<typename Promise>
    void await_suspend(std::coroutine_handle<Promise> handle) {
        auto& state = *owner.crash_;
        if (
          owner.scheduler_->trace_failed() || state.exception
          || state.failure) {
            seastar::schedule(&handle.promise());
            return;
        }
        if (
          owner.scheduler_->limits().total_events()
            - owner.scheduler_->executed_events()
          <= static_cast<std::uint64_t>(
               owner.scheduler_->limits().pending_events())
               + 1U) {
            state.failure = file_error(errc::resource_exhausted);
            seastar::schedule(&handle.promise());
            return;
        }
        bool published = false;
        try {
            auto id = state.work_ids.split(1);
            auto trace = state.work_trace.split(2);
            if (!id || !trace) {
                state.failure = !id ? id.error() : trace.error();
                seastar::schedule(&handle.promise());
                return;
            }
            id->release();
            state.work_slot.release();
            auto scheduled = owner.scheduler_->schedule(
              owner.scheduler_->now(),
              event_priority::highest(),
              [handle] noexcept {
                  if (
                    handle.promise().group()
                    == seastar::current_scheduling_group())
                      handle.resume();
                  else
                      seastar::schedule(&handle.promise());
              },
              {.kind = trace_event_kind::filesystem,
               .stable_id = state.active.value(),
               .coordinate_a = state.epoch,
               .coordinate_b = ++state.step},
              event_cleanup_policy::invoke,
              std::move(*trace));
            if (!scheduled) {
                state.failure = scheduled.error();
                seastar::schedule(&handle.promise());
                return;
            }
            published = true;
            auto slot = owner.scheduler_->reserve_event_slot();
            if (!slot)
                state.failure = slot.error();
            else
                state.work_slot = std::move(*slot);
        } catch (...) {
            state.exception = std::current_exception();
            if (!published) seastar::schedule(&handle.promise());
        }
    }
    void await_resume() const noexcept {}
};

struct fake_directory_cursor::state final : runtime::shard_affine {
    state(
      fake_file_system& source,
      seastar::lw_shared_ptr<runtime::detail::directory_cursor_memory> budget)
      : owner(&source)
      , memory(std::move(budget))
      , handle(seastar::make_lw_shared<fake_file_system::open_handle_state>()) {
        handle->generation = source.generation_;
    }
    ~state() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-FAKE-DIRECTORY-CLOSED"},
          !opened && !busy && !closing,
          "directory cursor destroyed before joined close");
    }
    void release() {
        if (object) owner->release_handle_reference(*object, handle);
        opened = false;
        lookahead.reset();
        memory = {};
    }

    seastar::future<runtime::result<runtime::directory_page>> read_page(
      runtime::directory_page_limits limits,
      seastar::semaphore_units<> reservation,
      seastar::gate::holder holder) {
        busy = true;
        auto idle = seastar::defer([this] noexcept { busy = false; });
        static_cast<void>(holder);
        try {
            auto outcome = co_await owner->submit_cursor(
              *this,
              fake_file_system::pending_kind::cursor_next,
              runtime::builtin_fault_point::directory_cursor_next,
              limits,
              std::move(reservation));
            if (!outcome) {
                const auto cause = runtime::file_detail(outcome.error());
                const bool page_limit
                  = outcome.error().code() == errc::resource_exhausted && cause
                    && *cause == runtime::file_failure_detail::unknown;
                const bool admission
                  = outcome.error().code() == errc::queue_full && cause
                    && (*cause == runtime::file_failure_detail::unknown || *cause == runtime::file_failure_detail::admission_not_dispatched);
                if (!page_limit && !admission) failed = outcome.error();
                co_return runtime::failure(outcome.error());
            }
            co_return std::get<runtime::directory_page>(std::move(*outcome));
        } catch (...) {
            exception = std::current_exception();
            throw;
        }
    }

    seastar::future<runtime::result<void>>
    sync_directory(seastar::gate::holder holder) {
        busy = true;
        auto idle = seastar::defer([this] noexcept { busy = false; });
        static_cast<void>(holder);
        try {
            auto outcome = co_await owner->submit_cursor(
              *this,
              fake_file_system::pending_kind::cursor_sync,
              runtime::builtin_fault_point::directory_sync);
            if (!outcome) {
                auto detail = runtime::file_detail(outcome.error());
                const bool admission
                  = outcome.error().code() == errc::queue_full && detail
                    && (*detail == runtime::file_failure_detail::unknown || *detail == runtime::file_failure_detail::admission_not_dispatched);
                if (!admission) failed = outcome.error();
                co_return runtime::failure(outcome.error());
            }
            co_return runtime::result<void>{};
        } catch (...) {
            exception = std::current_exception();
            throw;
        }
    }

    seastar::future<runtime::result<void>> drain() {
        closing = true;
        co_await operations.close();
        try {
            if (
              handle->generation == owner->generation_
              && owner->state_ == fake_file_system_state::open) {
                auto outcome = co_await owner->submit_cursor(
                  *this,
                  fake_file_system::pending_kind::cursor_close,
                  runtime::builtin_fault_point::directory_cursor_close);
                if (!outcome && !failed && !exception) failed = outcome.error();
            }
        } catch (...) {
            if (!exception && !failed) exception = std::current_exception();
        }
        release();
        closing = false;
        if (exception) std::rethrow_exception(exception);
        if (failed) co_return runtime::failure(*failed);
        co_return runtime::result<void>{};
    }

    fake_file_system* owner;
    seastar::lw_shared_ptr<runtime::detail::directory_cursor_memory> memory;
    seastar::lw_shared_ptr<fake_file_system::open_handle_state> handle;
    std::optional<fake_object_id> object;
    std::string resume;
    std::optional<runtime::directory_entry> lookahead;
    seastar::gate operations;
    std::optional<runtime::operation_error> failed;
    std::exception_ptr exception;
    bool opened{false}, busy{false}, closing{false}, end{false};
};

fake_directory_cursor::fake_directory_cursor(
  std::unique_ptr<state> value) noexcept
  : state_(std::move(value)) {}
fake_directory_cursor::fake_directory_cursor(
  fake_directory_cursor&& other) noexcept {
    if (other.state_) other.state_->assert_current();
    state_ = std::move(other.state_);
}
fake_directory_cursor&
fake_directory_cursor::operator=(fake_directory_cursor&& other) noexcept {
    if (state_) state_->assert_current();
    if (other.state_) other.state_->assert_current();
    if (this != &other) state_ = std::move(other.state_);
    return *this;
}
fake_directory_cursor::~fake_directory_cursor() = default;

seastar::future<runtime::result<runtime::directory_page>>
fake_directory_cursor::next(runtime::directory_page_limits limits) {
    if (!state_)
        return seastar::make_ready_future<
          runtime::result<runtime::directory_page>>(
          runtime::failure(file_error(errc::closed)));
    auto& state = *state_;
    state.assert_current();
    if (auto valid = limits.validate(); !valid)
        return seastar::make_ready_future<
          runtime::result<runtime::directory_page>>(
          runtime::failure(valid.error()));
    if (!state.opened || state.closing)
        return seastar::make_ready_future<
          runtime::result<runtime::directory_page>>(
          runtime::failure(file_error(errc::closed)));
    if (state.exception)
        return seastar::make_exception_future<
          runtime::result<runtime::directory_page>>(state.exception);
    if (state.failed)
        return seastar::make_ready_future<
          runtime::result<runtime::directory_page>>(
          runtime::failure(*state.failed));
    if (state.handle->generation != state.owner->generation_)
        return seastar::make_ready_future<
          runtime::result<runtime::directory_page>>(
          runtime::failure(file_error(errc::aborted)));
    auto reservation = seastar::try_get_units(state.memory->page, 1);
    if (state.busy || !reservation)
        return seastar::make_ready_future<
          runtime::result<runtime::directory_page>>(runtime::failure(
          runtime::make_file_error(
            errc::queue_full,
            runtime::file_failure_detail::admission_not_dispatched)));
    return state.read_page(
      limits, std::move(*reservation), state.operations.hold());
}

seastar::future<runtime::result<void>> fake_directory_cursor::sync() {
    auto reject = [](runtime::operation_error error) {
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(std::move(error)));
    };
    if (!state_) return reject(file_error(errc::closed));
    auto& state = *state_;
    state.assert_current();
    if (!state.opened || state.closing) return reject(file_error(errc::closed));
    if (state.exception)
        return seastar::make_exception_future<runtime::result<void>>(
          state.exception);
    if (state.failed) return reject(*state.failed);
    if (state.handle->generation != state.owner->generation_)
        return reject(file_error(errc::aborted));
    if (state.busy)
        return reject(
          runtime::make_file_error(
            errc::queue_full,
            runtime::file_failure_detail::admission_not_dispatched));
    return state.sync_directory(state.operations.hold());
}

seastar::future<runtime::result<void>> fake_directory_cursor::close() {
    if (!state_)
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::result<void>{});
    auto& state = *state_;
    state.assert_current();
    if (state.closing)
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(
            runtime::make_file_error(
              errc::queue_full,
              runtime::file_failure_detail::admission_not_dispatched)));
    if (!state.opened) {
        if (state.exception)
            return seastar::make_exception_future<runtime::result<void>>(
              state.exception);
        return seastar::make_ready_future<runtime::result<void>>(
          state.failed ? runtime::result<void>{runtime::failure(*state.failed)}
                       : runtime::result<void>{});
    }
    return state.drain();
}

seastar::future<runtime::result<fake_directory_cursor>>
fake_file_system::open_directory(runtime::file_path path) {
    assert_current();
    auto canonical = resolve(path.value());
    if (!canonical) co_return runtime::failure(canonical.error());
    auto slot = seastar::try_get_units(*cursor_slots_, 1);
    if (!slot)
        co_return runtime::failure(
          runtime::make_file_error(
            errc::queue_full,
            runtime::file_failure_detail::admission_not_dispatched));
    auto memory
      = seastar::make_lw_shared<runtime::detail::directory_cursor_memory>(
        cursor_slots_, std::move(*slot));
    auto cursor = std::make_unique<fake_directory_cursor::state>(
      *this, std::move(memory));
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::cursor_open,
      runtime::builtin_fault_point::directory_cursor_open};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    metadata.cursor = cursor.get();
    operation.open_slot = true;
    const auto existing = lookup(*metadata.path);
    if (existing) operation.object = *existing;
    try {
        auto outcome = co_await submit(
          std::move(operation),
          existing ? runtime::fault_object_key::from_u64(existing->value())
                   : runtime::fault_object_key::none(),
          byte_count{},
          {.kind = trace_event_kind::filesystem,
           .stable_id = next_operation_id_});
        if (!outcome) {
            cursor->release();
            co_return runtime::failure(outcome.error());
        }
    } catch (...) {
        cursor->release();
        throw;
    }
    co_return fake_directory_cursor{std::move(cursor)};
}

seastar::future<runtime::result<fake_file_system::pending_value>>
fake_file_system::submit_cursor(
  fake_directory_cursor::state& cursor,
  pending_kind kind,
  runtime::builtin_fault_point point,
  runtime::directory_page_limits limits,
  std::optional<seastar::semaphore_units<>> reservation) {
    if (cursor.handle->generation != generation_)
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(file_error(errc::aborted)));
    prepared_operation operation{
      fake_operation_id{next_operation_id_}, kind, point};
    operation.object = cursor.object;
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.cursor = &cursor;
    metadata.page_limits = limits;
    metadata.page_reservation = std::move(reservation);
    if (kind == pending_kind::cursor_sync) {
        operation.fault_b = 1;
        // The cursor's handle holds its directory, and an object never
        // changes kind.
        metadata.sync_cover = cover_directory(*cursor.object);
        KWAQUE_INVARIANT(
          fake_directory_transaction_invariant,
          metadata.sync_cover.has_value(),
          "a directory cursor's object is not a directory");
    }
    if (kind == pending_kind::cursor_next) {
        operation.fault_a = limits.maximum_entries.value();
        operation.fault_b = limits.maximum_name_bytes.value();
    }
    return submit(
      std::move(operation),
      runtime::fault_object_key::from_u64(cursor.object->value()),
      byte_count{},
      {.kind = trace_event_kind::filesystem, .stable_id = next_operation_id_});
}

runtime::result<runtime::directory_page> fake_file_system::read_cursor_page(
  fake_directory_cursor::state& cursor,
  runtime::directory_page_limits limits,
  seastar::semaphore_units<> reservation) {
    auto* selected = find_inode(*cursor.object);
    const auto& directory = std::get<directory_state>(selected->state);
    auto resume = cursor.resume;
    auto lookahead = cursor.lookahead;
    bool end = cursor.end;
    const auto& start = lookahead ? lookahead->name.value() : resume;
    auto durable = directory.durable.upper_bound(start);
    auto changed = directory.unsynced.upper_bound(start);
    seastar::chunked_vector<runtime::directory_entry> entries;
    std::uint64_t name_bytes = 0;
    // Bound tombstone work as well as emitted entries. An empty nonterminal
    // page can advance past deletions without monopolizing the reactor.
    for (std::size_t scanned = 0;
         !end && scanned < 1024
         && entries.size() < limits.maximum_entries.value();
         ++scanned) {
        if (!lookahead) {
            if (
              durable == directory.durable.end()
              && changed == directory.unsynced.end()) {
                end = true;
                break;
            }
            const bool take_durable
              = changed == directory.unsynced.end()
                || (durable != directory.durable.end()
                    && unsigned_name_less{}(durable->first, changed->first));
            const bool take_changed
              = durable == directory.durable.end()
                || (changed != directory.unsynced.end()
                    && unsigned_name_less{}(changed->first, durable->first));
            std::string_view name;
            std::optional<fake_object_id> id;
            if (take_durable) {
                name = durable->first;
                id = durable->second;
                ++durable;
            } else if (take_changed) {
                name = changed->first;
                id = changed->second;
                ++changed;
            } else {
                name = changed->first;
                id = changed->second;
                ++durable;
                ++changed;
            }
            if (!id) {
                resume = name;
                continue;
            }
            auto checked = runtime::file_name::make(name);
            if (!checked) return runtime::failure(checked.error());
            lookahead.emplace(
              runtime::directory_entry{
                .name = std::move(*checked),
                .kind = find_inode(*id)->kind == fake_file_kind::regular
                          ? runtime::file_kind::regular
                          : runtime::file_kind::directory});
        }
        const auto size = lookahead->name.value().size();
        if (size > limits.maximum_name_bytes.value() - name_bytes) {
            if (entries.empty()) {
                cursor.lookahead = std::move(lookahead);
                return runtime::failure(file_error(errc::resource_exhausted));
            }
            break;
        }
        resume = lookahead->name.value();
        entries.push_back(std::move(*lookahead));
        lookahead.reset();
        name_bytes += size;
    }
    auto listing = runtime::directory_listing::make(
      std::move(entries),
      {.maximum_entries = limits.maximum_entries,
       .maximum_name_bytes = limits.maximum_name_bytes});
    if (!listing) return runtime::failure(listing.error());
    runtime::directory_page page{
      std::move(*listing), end, cursor.memory, std::move(reservation)};
    cursor.resume = std::move(resume);
    cursor.lookahead = std::move(lookahead);
    cursor.end = end;
    return page;
}

class fake_file_system::native_file_impl final : public seastar::file_impl {
public:
    native_file_impl(
      fake_file_system& owner,
      fake_object_id object,
      runtime::file_access access,
      std::uint64_t generation,
      seastar::lw_shared_ptr<open_handle_state> handle) noexcept
      : owner_(&owner)
      , object_(object)
      , access_(access)
      , generation_(generation)
      , handle_(std::move(handle)) {
        handle_->generation = generation;
        _memory_dma_alignment = owner.config_.memory_dma_alignment;
        _disk_read_dma_alignment = owner.config_.disk_read_dma_alignment;
        _disk_write_dma_alignment = owner.config_.disk_write_dma_alignment;
        _disk_overwrite_dma_alignment
          = owner.config_.disk_overwrite_dma_alignment;
        _read_max_length = owner.config_.native_max_length;
        _write_max_length = owner.config_.native_max_length;
    }

    native_file_impl(const native_file_impl&) = delete;
    native_file_impl& operator=(const native_file_impl&) = delete;
    native_file_impl(native_file_impl&&) = delete;
    native_file_impl& operator=(native_file_impl&&) = delete;

    ~native_file_impl() override {
        owner_->release_handle_reference(object_, handle_);
    }

    seastar::future<std::size_t> write_dma(
      std::uint64_t position,
      const void* buffer,
      std::size_t length,
      seastar::io_intent* intent) final {
        owner_->assert_current();
        handle_->assert_current();
        if (!valid_dma(
              pending_kind::write,
              position,
              buffer,
              length,
              _write_max_length)) {
            return seastar::make_exception_future<std::size_t>(
              std::system_error(
                std::make_error_code(std::errc::invalid_argument)));
        }
        if (access_ == runtime::file_access::read_only) {
            return seastar::make_exception_future<std::size_t>(
              std::system_error(
                std::make_error_code(std::errc::permission_denied)));
        }
        if (owner_->write_observer_)
            owner_->write_observer_(object_, position, length);
        tell(
          {.what = fake_device_step::kind::write_asked,
           .file = object_,
           .position = position,
           .data = {static_cast<const char*>(buffer), length}});
        return owner_
          ->submit_file_operation(
            pending_kind::write,
            runtime::builtin_fault_point::file_write,
            object_,
            position,
            length,
            static_cast<const char*>(buffer),
            nullptr,
            intent,
            generation_,
            handle_)
          .then([this, position](runtime::result<pending_value> outcome) {
              auto value = native_value(std::move(outcome));
              const auto written = static_cast<std::size_t>(
                std::get<byte_count>(value).value());
              tell(
                {.what = fake_device_step::kind::write_ended,
                 .file = object_,
                 .position = position,
                 .written = written});
              return written;
          });
    }

    seastar::future<std::size_t>
    write_dma(std::uint64_t, std::vector<iovec>, seastar::io_intent*) final {
        owner_->assert_current();
        handle_->assert_current();
        return unsupported<std::size_t>();
    }

    seastar::future<std::size_t> read_dma(
      std::uint64_t position,
      void* buffer,
      std::size_t length,
      seastar::io_intent* intent) final {
        owner_->assert_current();
        handle_->assert_current();
        if (!valid_dma(
              pending_kind::read, position, buffer, length, _read_max_length)) {
            return seastar::make_exception_future<std::size_t>(
              std::system_error(
                std::make_error_code(std::errc::invalid_argument)));
        }
        if (access_ == runtime::file_access::write_only) {
            return seastar::make_exception_future<std::size_t>(
              std::system_error(
                std::make_error_code(std::errc::permission_denied)));
        }
        if (owner_->read_observer_)
            owner_->read_observer_(object_, position, length);
        return owner_
          ->submit_file_operation(
            pending_kind::read,
            runtime::builtin_fault_point::file_read,
            object_,
            position,
            length,
            nullptr,
            static_cast<char*>(buffer),
            intent,
            generation_)
          .then([](runtime::result<pending_value> outcome) {
              auto value = native_value(std::move(outcome));
              return static_cast<std::size_t>(
                std::get<byte_count>(value).value());
          });
    }

    seastar::future<std::size_t>
    read_dma(std::uint64_t, std::vector<iovec>, seastar::io_intent*) final {
        owner_->assert_current();
        handle_->assert_current();
        return unsupported<std::size_t>();
    }

    seastar::future<seastar::temporary_buffer<std::uint8_t>> dma_read_bulk(
      std::uint64_t position,
      std::size_t length,
      seastar::io_intent* intent) final {
        owner_->assert_current();
        handle_->assert_current();
        if (handle_->lifecycle != handle_lifecycle::open) {
            return closed<seastar::temporary_buffer<std::uint8_t>>();
        }
        if (access_ == runtime::file_access::write_only) {
            return seastar::make_exception_future<
              seastar::temporary_buffer<std::uint8_t>>(std::system_error(
              std::make_error_code(std::errc::permission_denied)));
        }
        if (owner_->read_observer_)
            owner_->read_observer_(object_, position, length);
        return owner_
          ->submit_file_operation(
            pending_kind::bulk_read,
            runtime::builtin_fault_point::file_read,
            object_,
            position,
            length,
            nullptr,
            nullptr,
            intent,
            generation_)
          .then([](runtime::result<pending_value> outcome) {
              auto value = native_value(std::move(outcome));
              return std::get<seastar::temporary_buffer<std::uint8_t>>(
                std::move(value));
          });
    }

    seastar::future<> flush() final {
        // A handle opened for synchronized writes asks the device for nothing:
        // its writes were durable when they completed.
        if (handle_->synchronous) {
            owner_->assert_current();
            handle_->assert_current();
            if (handle_->lifecycle != handle_lifecycle::open) return closed<>();
            if (generation_ != owner_->generation_)
                return seastar::make_exception_future<>(std::system_error(
                  std::make_error_code(std::errc::operation_canceled)));
            return seastar::make_ready_future<>();
        }
        auto flushed = void_operation(
          pending_kind::flush, runtime::builtin_fault_point::file_flush, 0);
        // Unobserved, it takes no task more.
        if (!owner_->step_observer_) return flushed;
        return std::move(flushed).then([this] {
            tell(
              {.what = fake_device_step::kind::flush_ended, .file = object_});
        });
    }

    seastar::future<struct stat> stat() final {
        return size().then([](std::uint64_t length) {
            struct stat status{};
            status.st_mode = S_IFREG | 0600;
            status.st_size = static_cast<off_t>(length);
            return status;
        });
    }

    seastar::future<> truncate(std::uint64_t length) final {
        owner_->assert_current();
        handle_->assert_current();
        if (access_ == runtime::file_access::read_only) {
            return seastar::make_exception_future<>(std::system_error(
              std::make_error_code(std::errc::permission_denied)));
        }
        return void_operation(
          pending_kind::truncate,
          runtime::builtin_fault_point::file_truncate,
          length);
    }

    seastar::future<> discard(std::uint64_t, std::uint64_t) final {
        owner_->assert_current();
        handle_->assert_current();
        return unsupported<>();
    }

    seastar::future<> allocate(std::uint64_t, std::uint64_t) final {
        owner_->assert_current();
        handle_->assert_current();
        return unsupported<>();
    }

    // The runtime refuses a range starting before the end, so a supported call
    // is a zero-extension: the modeled truncate, with its faults and durability
    // rules.
    seastar::future<>
    write_zeroes(std::uint64_t position, std::uint64_t length) final {
        owner_->assert_current();
        handle_->assert_current();
        if (!owner_->config_.write_zeroes) return unsupported<>();
        if (access_ == runtime::file_access::read_only) {
            return seastar::make_exception_future<>(std::system_error(
              std::make_error_code(std::errc::permission_denied)));
        }
        if (length > std::numeric_limits<std::uint64_t>::max() - position) {
            return seastar::make_exception_future<>(std::system_error(
              std::make_error_code(std::errc::file_too_large)));
        }
        return void_operation(
          pending_kind::truncate,
          runtime::builtin_fault_point::file_truncate,
          position + length);
    }

    seastar::future<std::uint64_t> size() final {
        owner_->assert_current();
        handle_->assert_current();
        if (handle_->lifecycle != handle_lifecycle::open) {
            return closed<std::uint64_t>();
        }
        return owner_
          ->submit_file_operation(
            pending_kind::size,
            runtime::builtin_fault_point::file_size,
            object_,
            0,
            0,
            nullptr,
            nullptr,
            nullptr,
            generation_)
          .then([](runtime::result<pending_value> outcome) {
              return std::get<std::uint64_t>(native_value(std::move(outcome)));
          });
    }

    bool supports_checked_close() const noexcept final { return true; }
    seastar::future<> close() final { return close_impl(false); }
    seastar::future<> close_checked() final { return close_impl(true); }

    seastar::future<> close_impl(bool checked) {
        owner_->assert_current();
        handle_->assert_current();
        if (handle_->lifecycle == handle_lifecycle::closed) {
            return seastar::make_ready_future<>();
        }
        if (generation_ != owner_->generation_) {
            owner_->release_handle_reference(object_, handle_);
            return seastar::make_ready_future<>();
        }
        if (handle_->lifecycle == handle_lifecycle::closing) {
            return closed<>();
        }
        handle_->lifecycle = handle_lifecycle::closing;
        try {
            return owner_
              ->submit_file_operation(
                pending_kind::close,
                runtime::builtin_fault_point::file_close,
                object_,
                0,
                0,
                nullptr,
                nullptr,
                nullptr,
                generation_,
                handle_)
              .then_wrapped(
                [owner = owner_, object = object_, handle = handle_, checked](
                  seastar::future<runtime::result<pending_value>> done) {
                    try {
                        static_cast<void>(native_value(done.get()));
                        handle->lifecycle = handle_lifecycle::closed;
                    } catch (...) {
                        owner->release_handle_reference(object, handle);
                        if (checked) throw;
                    }
                });
        } catch (...) {
            owner_->release_handle_reference(object_, handle_);
            if (checked) return seastar::current_exception_as_future<>();
            return seastar::make_ready_future<>();
        }
    }

    seastar::subscription<seastar::directory_entry> list_directory(
      std::function<seastar::future<>(seastar::directory_entry)> next) final {
        owner_->assert_current();
        handle_->assert_current();
        unsupported_listing_
          = std::make_unique<seastar::stream<seastar::directory_entry>>();
        auto subscription = unsupported_listing_->listen(std::move(next));
        unsupported_listing_->set_exception(
          std::system_error(
            std::make_error_code(std::errc::operation_not_supported)));
        return subscription;
    }

private:
    [[nodiscard]] bool valid_dma(
      pending_kind kind,
      std::uint64_t position,
      const void* buffer,
      std::size_t length,
      std::size_t maximum) const noexcept {
        const auto disk_alignment = kind != pending_kind::write
                                      ? _disk_read_dma_alignment
                                    : owner_->is_overwrite(
                                        object_, position, length)
                                      ? _disk_overwrite_dma_alignment
                                      : _disk_write_dma_alignment;
        return length != 0 && length <= maximum
               && handle_->lifecycle == handle_lifecycle::open
               && position % disk_alignment == 0 && length % disk_alignment == 0
               && std::bit_cast<std::uintptr_t>(buffer) % _memory_dma_alignment
                    == 0;
    }

    template<typename T = void>
    static seastar::future<T> unsupported() {
        return seastar::make_exception_future<T>(std::system_error(
          std::make_error_code(std::errc::operation_not_supported)));
    }

    template<typename T = void>
    static seastar::future<T> closed() {
        return seastar::make_exception_future<T>(std::system_error(
          std::make_error_code(std::errc::bad_file_descriptor)));
    }

    void tell(const fake_device_step& step) const noexcept {
        if (owner_->step_observer_) owner_->step_observer_(step);
    }

    seastar::future<> void_operation(
      pending_kind kind,
      runtime::builtin_fault_point point,
      std::uint64_t value) {
        owner_->assert_current();
        handle_->assert_current();
        if (handle_->lifecycle != handle_lifecycle::open) {
            return closed<>();
        }
        return owner_
          ->submit_file_operation(
            kind,
            point,
            object_,
            value,
            0,
            nullptr,
            nullptr,
            nullptr,
            generation_)
          .then([](runtime::result<pending_value> outcome) {
              static_cast<void>(native_value(std::move(outcome)));
          });
    }

    fake_file_system* owner_;
    fake_object_id object_;
    runtime::file_access access_;
    std::uint64_t generation_;
    seastar::lw_shared_ptr<open_handle_state> handle_;
    std::unique_ptr<seastar::stream<seastar::directory_entry>>
      unsupported_listing_;
};

fake_file_system::pending_table::pending_table(std::size_t capacity) {
    auto remaining = capacity;
    while (remaining != 0) {
        const auto count = std::min(remaining, entries_per_chunk);
        chunks_.emplace_back(count);
        remaining -= count;
    }
    indices_.reserve(capacity);
    free_slots_.reserve(capacity);
    for (std::size_t index = capacity; index != 0; --index) {
        free_slots_.push_back(index - 1U);
    }
}

fake_file_system::pending_table::slot&
fake_file_system::pending_table::slot_at(std::size_t index) noexcept {
    return chunks_[index / entries_per_chunk][index % entries_per_chunk];
}

std::pair<fake_file_system::pending_operation*, bool>
fake_file_system::pending_table::try_emplace(
  std::uint64_t key, prepared_operation operation) {
    if (indices_.contains(key)) {
        return {nullptr, false};
    }
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      !free_slots_.empty(),
      "fake pending table exceeded its fixed capacity");
    const auto index = free_slots_.back();
    free_slots_.pop_back();
    auto& selected = slot_at(index);
    selected.emplace(std::move(operation));
    try {
        const auto [position, inserted] = indices_.try_emplace(key, index);
        static_cast<void>(position);
        if (!inserted) {
            selected.reset();
            free_slots_.push_back(index);
            return {nullptr, false};
        }
    } catch (...) {
        selected.reset();
        free_slots_.push_back(index);
        throw;
    }
    return {&*selected, true};
}

fake_file_system::pending_operation&
fake_file_system::pending_table::at(std::uint64_t key) noexcept {
    auto* found = find(key);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      found != nullptr,
      "fake pending table lost a live operation");
    return *found;
}

fake_file_system::pending_operation*
fake_file_system::pending_table::find_any(std::uint64_t key) noexcept {
    const auto found = indices_.find(key);
    return found == indices_.end() ? nullptr : &*slot_at(found->second);
}

fake_file_system::pending_operation*
fake_file_system::pending_table::find(std::uint64_t key) noexcept {
    auto* operation = find_any(key);
    if (operation != nullptr) operation->assert_current();
    return operation;
}

bool fake_file_system::pending_table::erase(std::uint64_t key) noexcept {
    const auto found = indices_.find(key);
    if (found == indices_.end()) {
        return false;
    }
    const auto index = found->second;
    indices_.erase(found);
    slot_at(index).reset();
    free_slots_.push_back(index);
    return true;
}

void fake_file_system::pending_table::copy_keys(
  std::vector<std::uint64_t>& output) const noexcept {
    output.clear();
    for (const auto& chunk : chunks_) {
        for (const auto& slot : chunk) {
            if (slot) {
                KWAQUE_INVARIANT(
                  fake_storage_transaction_invariant,
                  output.size() != output.capacity(),
                  "fake pending-key worklist exceeded reserved capacity");
                output.push_back(slot->id.value());
            }
        }
    }
}

fake_file_system::object_worklist::object_worklist(std::size_t capacity)
  : capacity_(capacity) {
    auto remaining = capacity;
    while (remaining != 0) {
        const auto count = std::min(remaining, entries_per_chunk);
        chunks_.emplace_back(count);
        remaining -= count;
    }
}

void fake_file_system::object_worklist::push_back(std::uint64_t id) noexcept {
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      size_ < capacity_,
      "fake object collection worklist exceeded its fixed capacity");
    chunks_[size_ / entries_per_chunk][size_ % entries_per_chunk] = id;
    ++size_;
}

std::uint64_t fake_file_system::object_worklist::operator[](
  std::size_t index) const noexcept {
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      index < size_,
      "fake object collection worklist index out of range");
    return chunks_[index / entries_per_chunk][index % entries_per_chunk];
}

runtime::result<canonical_fake_path> fake_file_system::canonicalize(
  std::string_view input,
  const std::vector<std::string>& base,
  std::size_t minimum_depth,
  bool require_absolute) {
    if (input.size() > fake_path_bytes_max) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    if (
      input.empty() || input.find('\0') != std::string_view::npos
      || (require_absolute && input.front() != '/')) {
        return runtime::failure(file_error(errc::invalid_argument));
    }

    std::vector<std::string> components = input.front() == '/'
                                            ? std::vector<std::string>{}
                                            : base;
    const auto floor = input.front() == '/' ? std::size_t{0} : minimum_depth;
    std::size_t begin = 0;
    while (begin < input.size()) {
        while (begin < input.size() && input[begin] == '/') {
            ++begin;
        }
        if (begin == input.size()) {
            break;
        }
        const auto separator = input.find('/', begin);
        const auto end = separator == std::string_view::npos ? input.size()
                                                             : separator;
        const auto component = input.substr(begin, end - begin);
        begin = end;
        if (component == ".") {
            continue;
        }
        if (component == "..") {
            if (components.size() == floor) {
                return runtime::failure(file_error(errc::invalid_argument));
            }
            components.pop_back();
            continue;
        }
        if (component.size() > fake_path_component_bytes_max) {
            return runtime::failure(file_error(errc::out_of_range));
        }
        components.emplace_back(component);
    }

    std::size_t bytes = 1;
    for (const auto& component : components) {
        bytes += component.size() + static_cast<std::size_t>(bytes != 1);
    }
    if (bytes > fake_path_bytes_max) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    std::string canonical;
    canonical.reserve(bytes);
    canonical.push_back('/');
    for (std::size_t index = 0; index < components.size(); ++index) {
        if (index != 0) {
            canonical.push_back('/');
        }
        canonical.append(components[index]);
    }
    return canonical_fake_path{std::move(canonical), std::move(components)};
}

std::uint64_t
fake_file_system::retained_path_size(const canonical_fake_path& path) noexcept {
    std::uint64_t retained = path.bytes().size();
    for (const auto& component : path.components()) {
        retained += component.size();
    }
    return retained;
}

bool fake_file_system::unsigned_name_less::operator()(
  std::string_view left, std::string_view right) const noexcept {
    return std::lexicographical_compare(
      left.begin(),
      left.end(),
      right.begin(),
      right.end(),
      [](char lhs, char rhs) {
          return static_cast<unsigned char>(lhs)
                 < static_cast<unsigned char>(rhs);
      });
}

runtime::result<canonical_fake_path>
fake_file_system::canonicalize_root(std::string_view root) {
    return canonicalize(root, {}, 0, true);
}

runtime::result<canonical_fake_path>
fake_file_system::validate_config(const fake_file_system_config& config) {
    if (
      config.device_scope == 0 || config.device_scope > (UINT64_MAX >> 8U)
      || static_cast<std::uint8_t>(config.failed_flush)
           > static_cast<std::uint8_t>(fake_failed_flush::revert))
        return runtime::failure(file_error(errc::invalid_argument));
    if (config.crash_policy) {
        const auto& policy = *config.crash_policy;
        if (
          policy.data_percent > 100 || policy.namespace_percent > 100
          || policy.eof_percent > 100 || policy.corrupt_percent > 100
          || policy.granule_bytes == 0
          || policy.granule_bytes > fake_file_page_bytes
          || (policy.granule_bytes & (policy.granule_bytes - 1U)) != 0
          || policy.maximum_namespace_groups == 0
          || policy.maximum_namespace_groups > 4096
          || policy.maximum_scratch_bytes.value() < 16_KiB
          || policy.maximum_scratch_bytes > maximum_fake_pending_bytes
          || (policy.namespace_survivors && policy.namespace_percent != 0))
            return runtime::failure(file_error(errc::invalid_argument));
    }
    if (
      config.space_error && *config.space_error != errc::permission_denied
      && *config.space_error != errc::unavailable
      && *config.space_error != errc::io_failure
      && *config.space_error != errc::resource_exhausted) {
        return runtime::failure(file_error(errc::invalid_argument));
    }
    if (
      config.logical_capacity.value() == 0
      || config.logical_capacity > maximum_fake_disk_capacity
      || config.maximum_objects == 0
      || config.maximum_objects > maximum_fake_file_objects
      || config.maximum_operation_bytes.value() == 0
      || config.maximum_operation_bytes > runtime::maximum_file_io_bytes
      || config.maximum_retained_path_bytes.value() == 0
      || config.maximum_retained_path_bytes > maximum_fake_retained_path_bytes
      || config.maximum_open_handles == 0
      || config.maximum_open_handles > maximum_fake_open_handles
      || config.maximum_pending_operations == 0
      || config.maximum_pending_operations > maximum_fake_pending_operations
      || config.maximum_pending_bytes.value() == 0
      || config.maximum_pending_bytes > maximum_fake_pending_bytes
      || config.base_latency.nanoseconds() == 0
      || config.read_latency_mean < config.read_latency_min
      || config.write_latency_mean < config.write_latency_min
      || config.maximum_pending_reads == 0
      || config.maximum_pending_reads > maximum_fake_pending_operations
      || config.maximum_pending_writes == 0
      || config.maximum_pending_writes > maximum_fake_pending_operations
      || !std::has_single_bit(config.memory_dma_alignment)
      || !std::has_single_bit(config.disk_read_dma_alignment)
      || !std::has_single_bit(config.disk_write_dma_alignment)
      || !std::has_single_bit(config.disk_overwrite_dma_alignment)
      || config.memory_dma_alignment > maximum_contiguous_allocation_bytes
      || config.disk_read_dma_alignment > maximum_contiguous_allocation_bytes
      || config.disk_write_dma_alignment > maximum_contiguous_allocation_bytes
      || config.disk_overwrite_dma_alignment
           > maximum_contiguous_allocation_bytes
      || config.native_max_length == 0
      || config.native_max_length > maximum_contiguous_allocation_bytes
      || config.native_max_length % config.disk_read_dma_alignment != 0
      || config.native_max_length % config.disk_write_dma_alignment != 0
      || config.native_max_length % config.disk_overwrite_dma_alignment != 0) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    auto root = canonicalize_root(config.virtual_root);
    if (!root) {
        return runtime::failure(root.error());
    }
    if (
      retained_path_size(*root) > config.maximum_retained_path_bytes.value()) {
        return runtime::failure(file_error(errc::resource_exhausted));
    }
    return root;
}

runtime::result<std::unique_ptr<fake_file_system>>
fake_file_system::make(fake_file_system_config config) {
    if (config.crash_policy)
        return runtime::failure(file_error(errc::unavailable));
    auto root = validate_config(config);
    if (!root) {
        return runtime::failure(root.error());
    }
    std::string{}.swap(config.virtual_root);
    return std::unique_ptr<fake_file_system>{new fake_file_system{
      std::move(config), std::move(*root), nullptr, nullptr}};
}

runtime::result<void> fake_file_system_config::validate_scheduling(
  const scheduler_limits& limits, runtime::monotonic_time now) const noexcept {
    const auto deadline = now.checked_add(base_latency);
    if (
      required_events() > limits.pending_events() || !deadline
      || *deadline > limits.maximum_deadline()) {
        return runtime::failure(file_error(errc::invalid_argument));
    }
    return {};
}

runtime::result<std::unique_ptr<fake_file_system>> fake_file_system::make(
  fake_file_system_config config,
  scheduler& event_scheduler,
  fault_schedule& faults) {
    event_scheduler.assert_current();
    faults.assert_current();
    auto root = validate_config(config);
    if (!root) {
        return runtime::failure(root.error());
    }
    if (
      auto valid = config.validate_scheduling(
        event_scheduler.limits(), event_scheduler.now());
      !valid) {
        return runtime::failure(valid.error());
    }
    // Every field that changes what the device does is recorded, so a replay
    // under another configuration refuses before a backend is published.
    const auto descriptor = trace_event_descriptor{
      .kind = trace_event_kind::filesystem,
      .stable_id = config.device_scope,
      .effect = trace_action::storage_configuration};
    codec::sha256_hasher hash;
    auto field = [&hash](std::uint64_t value) {
        std::array<std::uint8_t, 8> encoded{};
        for (std::size_t i = 0; i < 8; ++i)
            encoded[i] = static_cast<std::uint8_t>(value >> (i * 8U));
        hash.update(encoded.data(), encoded.size());
    };
    constexpr std::string_view tag{"storage-configuration-v1"};
    hash.update(tag.data(), tag.size());
    field(root->bytes().size());
    hash.update(root->bytes().data(), root->bytes().size());
    field(config.device_scope);
    field(config.logical_capacity.value());
    field(config.maximum_objects);
    field(config.maximum_operation_bytes.value());
    field(config.maximum_retained_path_bytes.value());
    field(config.maximum_open_handles);
    field(config.maximum_pending_operations);
    field(config.maximum_pending_bytes.value());
    field(config.base_latency.nanoseconds());
    field(config.read_latency_min.nanoseconds());
    field(config.read_latency_mean.nanoseconds());
    field(config.write_latency_min.nanoseconds());
    field(config.write_latency_mean.nanoseconds());
    field(config.maximum_pending_reads);
    field(config.maximum_pending_writes);
    field(config.memory_dma_alignment);
    field(config.disk_read_dma_alignment);
    field(config.disk_write_dma_alignment);
    field(config.disk_overwrite_dma_alignment);
    field(config.native_max_length);
    field(config.crash_policy.has_value());
    if (config.crash_policy) {
        const auto& policy = *config.crash_policy;
        field(policy.data_percent);
        field(policy.namespace_percent);
        field(policy.eof_percent);
        field(policy.corrupt_percent);
        field(policy.granule_bytes);
        field(policy.maximum_namespace_groups);
        field(policy.maximum_scratch_bytes.value());
        field(policy.namespace_survivors.has_value());
        field(policy.namespace_survivors.value_or(0));
    }
    field(config.space_override.has_value());
    if (config.space_override) {
        field(config.space_override->capacity().value());
        field(config.space_override->free().value());
        field(config.space_override->available().value());
        field(config.space_override->read_only());
        field(config.space_override->inodes());
        field(config.space_override->free_inodes());
    }
    field(
      config.space_error ? static_cast<std::uint64_t>(*config.space_error)
                         : 0U);
    field(config.write_zeroes);
    field(static_cast<std::uint8_t>(config.failed_flush));
    const auto configuration = storage_digest_fields(std::move(hash).final());
    auto reservation = event_scheduler.reserve_effect(
      descriptor, configuration);
    if (!reservation) return runtime::failure(reservation.error());
    std::string{}.swap(config.virtual_root);
    auto owner = std::unique_ptr<fake_file_system>{new fake_file_system{
      std::move(config), std::move(*root), &event_scheduler, &faults}};
    if (
      auto observed = event_scheduler.observe_effect(
        descriptor, configuration, *reservation);
      !observed)
        return runtime::failure(observed.error());
    return owner;
}

fake_file_system::fake_file_system(
  fake_file_system_config config,
  canonical_fake_path root,
  scheduler* event_scheduler,
  fault_schedule* faults)
  : config_(std::move(config))
  , root_(std::move(root))
  , scheduler_(event_scheduler)
  , faults_(faults)
  , pending_(config_.maximum_pending_operations)
  , cursor_slots_(
      seastar::make_lw_shared<seastar::semaphore>(config_.maximum_open_handles))
  , collection_worklist_(std::size_t{3} * config_.maximum_objects) {
    pending_ids_.reserve(config_.maximum_pending_operations);
    open_objects_.reserve(config_.maximum_open_handles);
    retained_path_bytes_ = retained_path_size(root_);
    const fake_object_id root_id{1};
    objects_.try_emplace(
      root_id.value(),
      std::make_unique<inode>(
        root_id,
        fake_file_kind::directory,
        std::variant<regular_file_state, directory_state>{
          std::in_place_type<directory_state>},
        1,
        1));
}

fake_file_system::~fake_file_system() {
    assert_current();
    if (scheduler_ != nullptr && scheduler_->trace_failed()) {
        static_cast<void>(scheduler_->discard_failed());
        if (
          const auto* failure = scheduler_->trace_failure();
          failure != nullptr) {
            discard_remaining(*failure);
        }
    }
    KWAQUE_INVARIANT(
      fake_storage_drained_invariant,
      !crash_ && pending_operations_ == 0 && pending_bytes_.value() == 0
        && pending_path_bytes_ == 0 && pending_opens_ == 0
        && pending_reads_ == 0 && pending_writes_ == 0
        && parked_operations_ == 0,
      "fake filesystem destroyed with pending work");
}

seastar::future<runtime::result<runtime::file>> fake_file_system::open(
  runtime::file_path path, runtime::file_open_options options) {
    assert_current();
    if (auto valid = options.validate(); !valid) {
        return seastar::make_ready_future<runtime::result<runtime::file>>(
          runtime::failure(valid.error()));
    }
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<runtime::result<runtime::file>>(
          runtime::failure(canonical.error()));
    }
    auto existing = lookup(*canonical);
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::open,
      runtime::builtin_fault_point::file_open};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    metadata.open_options = options;
    operation.open_slot = true;
    if (existing) {
        operation.object = *existing;
    }
    const auto object_key = existing ? runtime::fault_object_key::from_u64(
                                         existing->value())
                                     : runtime::fault_object_key::none();
    return submit(
             std::move(operation),
             object_key,
             byte_count{},
             trace_event_descriptor{
               .kind = trace_event_kind::filesystem,
               .stable_id = next_operation_id_,
             })
      .then(
        [](runtime::result<pending_value> outcome)
          -> runtime::result<runtime::file> {
            if (!outcome) {
                return runtime::failure(outcome.error());
            }
            auto opened = std::get<pending_open>(std::move(*outcome));
            return std::move(opened).publish();
        });
}

seastar::future<runtime::result<bool>>
fake_file_system::exists(runtime::file_path path) {
    assert_current();
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<runtime::result<bool>>(
          runtime::failure(canonical.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::exists,
      runtime::builtin_fault_point::file_exists};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
    }
    return submit(
             std::move(operation),
             existing ? runtime::fault_object_key::from_u64(existing->value())
                      : runtime::fault_object_key::none(),
             byte_count{},
             trace_event_descriptor{
               .kind = trace_event_kind::filesystem,
               .stable_id = next_operation_id_,
             })
      .then(
        [](runtime::result<pending_value> outcome) -> runtime::result<bool> {
            if (!outcome) {
                return runtime::failure(outcome.error());
            }
            return std::get<bool>(*outcome);
        });
}

seastar::future<runtime::result<runtime::file_status>>
fake_file_system::stat(runtime::file_path path) {
    assert_current();
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<
          runtime::result<runtime::file_status>>(
          runtime::failure(canonical.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::stat,
      runtime::builtin_fault_point::file_stat};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
    }
    return submit(
             std::move(operation),
             existing ? runtime::fault_object_key::from_u64(existing->value())
                      : runtime::fault_object_key::none(),
             byte_count{},
             trace_event_descriptor{
               .kind = trace_event_kind::filesystem,
               .stable_id = next_operation_id_,
             })
      .then(
        [](runtime::result<pending_value> outcome)
          -> runtime::result<runtime::file_status> {
            if (!outcome) {
                return runtime::failure(outcome.error());
            }
            return std::get<runtime::file_status>(*outcome);
        });
}

seastar::future<runtime::result<runtime::file_system_space>>
fake_file_system::space(runtime::file_path path) {
    assert_current();
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<
          runtime::result<runtime::file_system_space>>(
          runtime::failure(canonical.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::space,
      runtime::builtin_fault_point::filesystem_space};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
    }
    return submit(
             std::move(operation),
             existing ? runtime::fault_object_key::from_u64(existing->value())
                      : runtime::fault_object_key::none(),
             byte_count{},
             trace_event_descriptor{
               .kind = trace_event_kind::filesystem,
               .stable_id = next_operation_id_,
             })
      .then(
        [](runtime::result<pending_value> outcome)
          -> runtime::result<runtime::file_system_space> {
            if (!outcome) {
                return runtime::failure(outcome.error());
            }
            return std::get<runtime::file_system_space>(*outcome);
        });
}

seastar::future<runtime::result<runtime::directory_listing>>
fake_file_system::list(
  runtime::file_path path, runtime::directory_listing_limits limits) {
    assert_current();
    if (auto valid = limits.validate(); !valid) {
        return seastar::make_ready_future<
          runtime::result<runtime::directory_listing>>(
          runtime::failure(valid.error()));
    }
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<
          runtime::result<runtime::directory_listing>>(
          runtime::failure(canonical.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::list,
      runtime::builtin_fault_point::file_list};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    metadata.listing_limits = limits;
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
    }
    return submit(
             std::move(operation),
             existing ? runtime::fault_object_key::from_u64(existing->value())
                      : runtime::fault_object_key::none(),
             byte_count{},
             trace_event_descriptor{
               .kind = trace_event_kind::filesystem,
               .stable_id = next_operation_id_,
             })
      .then(
        [](runtime::result<pending_value> outcome)
          -> runtime::result<runtime::directory_listing> {
            if (!outcome) {
                return runtime::failure(outcome.error());
            }
            return std::get<runtime::directory_listing>(std::move(*outcome));
        });
}

namespace {

template<typename Result>
seastar::future<runtime::result<void>>
discard_pending_value(seastar::future<runtime::result<Result>> future) {
    return std::move(future).then(
      [](runtime::result<Result> outcome) -> runtime::result<void> {
          if (!outcome) {
              return runtime::failure(outcome.error());
          }
          return {};
      });
}

} // namespace

seastar::future<runtime::result<void>> fake_file_system::crash() {
    assert_current();
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::crash_control,
      runtime::builtin_fault_point::file};
    return discard_pending_value(submit(
      std::move(operation),
      runtime::fault_object_key::none(),
      byte_count{},
      trace_event_descriptor{
        .kind = trace_event_kind::filesystem,
        .stable_id = next_operation_id_,
      }));
}

void fake_file_system::power_on() noexcept {
    assert_current();
    down_ = false;
    // Descriptors are a process's: the next start's process has met no
    // refusal.
    descriptor_short_since_.reset();
}

seastar::future<runtime::result<void>> fake_file_system::stop() {
    assert_current();
    if (state_ == fake_file_system_state::stopping) {
        return stop_done_->get_shared_future();
    }
    if (state_ == fake_file_system_state::stopped) {
        return stop_done_ && stop_done_->available()
                 ? stop_done_->get_shared_future()
                 : seastar::make_ready_future<runtime::result<void>>(
                     runtime::result<void>{});
    }

    try {
        stop_done_.emplace();
    } catch (...) {
        return seastar::current_exception_as_future<runtime::result<void>>();
    }
    state_ = fake_file_system_state::stopping;
    operation_changed_.broadcast();
    if (scheduler_ == nullptr) {
        if (!crash_) invalidate_handles();
        finish_stop();
        return stop_done_->get_shared_future();
    }
    pending_.copy_keys(pending_ids_);
    std::ranges::sort(pending_ids_);
    for (const auto value : pending_ids_) {
        if (crash_ && value == crash_->active.value()) continue;
        auto* operation = pending_.find_any(value);
        if (operation == nullptr) {
            continue;
        }
        // Each ends in a turn of the shard that asked for it.
        const virtual_shard_turn turn{operation->owner().value()};
        if (auto scheduled = schedule_terminal(*operation); !scheduled) {
            if (!stop_failure_) {
                stop_failure_.emplace(scheduled.error());
            }
            KWAQUE_INVARIANT(
              fake_storage_transaction_invariant,
              scheduler_->trace_failed(),
              "reserved fake stop terminal event failed without divergence");
            break;
        }
    }

    if (scheduler_->trace_failed()) {
        if (!stop_failure_) {
            stop_failure_.emplace(*scheduler_->trace_failure());
        }
        static_cast<void>(scheduler_->discard_failed());
        discard_remaining(*scheduler_->trace_failure());
        if (!crash_) invalidate_handles();
    } else {
        if (!crash_) invalidate_handles();
    }
    if (
      state_ == fake_file_system_state::stopping && pending_operations_ == 0) {
        finish_stop();
    }
    return stop_done_->get_shared_future();
}

seastar::future<runtime::result<void>>
fake_file_system::create_directories(runtime::file_path path) {
    assert_current();
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(canonical.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::create_directories,
      runtime::builtin_fault_point::directory_create};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
    }
    return discard_pending_value(submit(
      std::move(operation),
      existing ? runtime::fault_object_key::from_u64(existing->value())
               : runtime::fault_object_key::none(),
      byte_count{},
      trace_event_descriptor{
        .kind = trace_event_kind::filesystem,
        .stable_id = next_operation_id_,
      }));
}

seastar::future<runtime::result<void>>
fake_file_system::remove_file(runtime::file_path path) {
    assert_current();
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(canonical.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::remove_file,
      runtime::builtin_fault_point::file_remove};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
    }
    return discard_pending_value(submit(
      std::move(operation),
      existing ? runtime::fault_object_key::from_u64(existing->value())
               : runtime::fault_object_key::none(),
      byte_count{},
      trace_event_descriptor{
        .kind = trace_event_kind::filesystem,
        .stable_id = next_operation_id_,
      }));
}

seastar::future<runtime::result<void>>
fake_file_system::remove_directory(runtime::file_path path) {
    assert_current();
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(canonical.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::remove_directory,
      runtime::builtin_fault_point::directory_remove};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
    }
    return discard_pending_value(submit(
      std::move(operation),
      existing ? runtime::fault_object_key::from_u64(existing->value())
               : runtime::fault_object_key::none(),
      byte_count{},
      trace_event_descriptor{
        .kind = trace_event_kind::filesystem,
        .stable_id = next_operation_id_,
      }));
}

seastar::future<runtime::result<void>> fake_file_system::rename(
  runtime::file_path source,
  runtime::file_path destination,
  runtime::file_rename_policy policy) {
    if (
      policy != runtime::file_rename_policy::replace
      && policy != runtime::file_rename_policy::no_replace)
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(
            runtime::make_file_error(
              errc::invalid_argument,
              runtime::file_failure_detail::admission_not_dispatched)));
    assert_current();
    auto from = resolve(source.value());
    auto to = resolve(destination.value());
    if (!from || !to) {
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(!from ? from.error() : to.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::rename,
      runtime::builtin_fault_point::file_rename};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*from);
    metadata.destination_path = std::move(*to);
    metadata.rename_policy = policy;
    operation.fault_b = static_cast<std::uint8_t>(policy);
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
    }
    return discard_pending_value(submit(
      std::move(operation),
      existing ? runtime::fault_object_key::from_u64(existing->value())
               : runtime::fault_object_key::none(),
      byte_count{},
      trace_event_descriptor{
        .kind = trace_event_kind::filesystem,
        .stable_id = next_operation_id_,
      }));
}

seastar::future<runtime::result<void>>
fake_file_system::sync_directory(runtime::file_path path) {
    assert_current();
    auto canonical = resolve(path.value());
    if (!canonical) {
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(canonical.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_},
      pending_kind::sync_directory,
      runtime::builtin_fault_point::directory_sync};
    auto& metadata = operation.payload.emplace<metadata_operation>();
    metadata.path = std::move(*canonical);
    const auto existing = lookup(*metadata.path);
    if (existing) {
        operation.object = *existing;
        metadata.sync_cover = cover_directory(*existing);
    }
    return discard_pending_value(submit(
      std::move(operation),
      existing ? runtime::fault_object_key::from_u64(existing->value())
               : runtime::fault_object_key::none(),
      byte_count{},
      trace_event_descriptor{
        .kind = trace_event_kind::filesystem,
        .stable_id = next_operation_id_,
      }));
}

runtime::result<canonical_fake_path>
fake_file_system::resolve(std::string_view input) const {
    assert_current();
    auto resolved = canonicalize(
      input, root_.components(), root_.components().size(), false);
    if (!resolved) {
        return runtime::failure(resolved.error());
    }
    if (!has_component_prefix(resolved->components(), root_.components())) {
        return runtime::failure(file_error(errc::invalid_argument));
    }
    return resolved;
}

fake_file_system::inode*
fake_file_system::find_inode(fake_object_id id) noexcept {
    const auto found = objects_.find(id.value());
    if (found == objects_.end()) {
        return nullptr;
    }
    found->second->assert_current();
    return found->second.get();
}

const fake_file_system::inode*
fake_file_system::find_inode(fake_object_id id) const noexcept {
    const auto found = objects_.find(id.value());
    if (found == objects_.end()) {
        return nullptr;
    }
    found->second->assert_current();
    return found->second.get();
}

bool fake_file_system::is_overwrite(
  fake_object_id id,
  std::uint64_t position,
  std::uint64_t length) const noexcept {
    assert_current();
    const auto* selected = find_inode(id);
    if (selected == nullptr || selected->kind != fake_file_kind::regular) {
        return false;
    }
    const auto size
      = std::get<regular_file_state>(selected->state).visible_size;
    return position <= size && length <= size - position;
}

runtime::result<fake_object_id>
fake_file_system::lookup(const canonical_fake_path& path) const noexcept {
    assert_current();
    if (!has_component_prefix(path.components(), root_.components())) {
        return runtime::failure(file_error(errc::invalid_argument));
    }
    fake_object_id current{1};
    for (std::size_t index = root_.components().size();
         index < path.components().size();
         ++index) {
        const auto* owner = find_inode(current);
        if (owner == nullptr) {
            return runtime::failure(file_error(errc::not_found));
        }
        if (owner->kind != fake_file_kind::directory) {
            return runtime::failure(file_error(errc::not_a_directory));
        }
        const auto child = visible_child(
          std::get<directory_state>(owner->state), path.components()[index]);
        if (!child) {
            return runtime::failure(file_error(errc::not_found));
        }
        current = *child;
    }
    return current;
}

runtime::result<fake_object_id> fake_file_system::lookup_parent(
  const canonical_fake_path& path) const noexcept {
    assert_current();
    if (path.components().size() <= root_.components().size()) {
        return runtime::failure(file_error(errc::invalid_argument));
    }
    fake_object_id current{1};
    for (std::size_t index = root_.components().size();
         index + 1U < path.components().size();
         ++index) {
        const auto* owner = find_inode(current);
        if (owner == nullptr || owner->kind != fake_file_kind::directory) {
            return runtime::failure(file_error(errc::not_a_directory));
        }
        const auto child = visible_child(
          std::get<directory_state>(owner->state), path.components()[index]);
        if (!child) {
            return runtime::failure(file_error(errc::not_found));
        }
        current = *child;
    }
    const auto* parent = find_inode(current);
    if (parent == nullptr || parent->kind != fake_file_kind::directory) {
        return runtime::failure(file_error(errc::not_a_directory));
    }
    return current;
}

std::optional<fake_object_id> fake_file_system::visible_child(
  const directory_state& directory, std::string_view name) noexcept {
    if (
      const auto changed = directory.unsynced.find(name);
      changed != directory.unsynced.end()) {
        return changed->second;
    }
    const auto durable = directory.durable.find(name);
    return durable == directory.durable.end()
             ? std::optional<fake_object_id>{}
             : std::optional<fake_object_id>{durable->second};
}

bool fake_file_system::directory_visible_empty(
  const directory_state& directory) const noexcept {
    for (const auto& [name, child] : directory.durable) {
        static_cast<void>(child);
        if (visible_child(directory, name)) {
            return false;
        }
    }
    for (const auto& [name, child] : directory.unsynced) {
        if (child && !directory.durable.contains(name)) {
            return false;
        }
    }
    return true;
}

std::int64_t fake_file_system::directory_change_path_delta(
  const directory_state& directory, std::string_view name) noexcept {
    return directory.unsynced.contains(name)
             ? 0
             : static_cast<std::int64_t>(name.size());
}

fake_file_system::namespace_transaction::namespace_transaction(
  fake_file_system& owner,
  namespace_change first,
  std::optional<namespace_change> second,
  std::uint64_t sequence)
  : owner_(owner) {
    if (!owner.config_.crash_policy) return;
    const auto bytes = first.name.size() + (second ? second->name.size() : 0U);
    if (
      owner.namespace_history_.size()
        == owner.config_.crash_policy->maximum_namespace_groups
      || owner.next_namespace_sequence_ == UINT64_MAX)
        throw runtime::detail::file_operation_exception{
          file_error(errc::resource_exhausted)};
    if (
      auto valid = owner.validate_path_delta(static_cast<std::int64_t>(bytes));
      !valid)
        throw runtime::detail::file_operation_exception{valid.error()};
    const auto id = sequence == 0 ? owner.next_namespace_sequence_ : sequence;
    auto [found, inserted] = owner.namespace_history_.try_emplace(
      id, namespace_group{.changes = {std::move(first), std::move(second)}});
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      inserted,
      "namespace sequence reused");
    id_ = id;
    for (const auto& change : found->second.changes) {
        if (!change) continue;
        ++owner.find_inode(change->parent)->history_references;
        if (change->before)
            ++owner.find_inode(*change->before)->history_references;
        if (change->after)
            ++owner.find_inode(*change->after)->history_references;
        owner.history_name_bytes_ += change->name.size();
    }
}

fake_file_system::namespace_transaction::~namespace_transaction() {
    if (id_ == 0 || committed_) return;
    auto found = owner_.namespace_history_.find(id_);
    owner_.release_namespace_group(found->second);
    owner_.namespace_history_.erase(found);
}

void fake_file_system::namespace_transaction::commit() noexcept {
    if (id_ == 0) return;
    owner_.namespace_history_.find(id_)->second.committed = true;
    owner_.next_namespace_sequence_ = std::max(
      owner_.next_namespace_sequence_, id_ + 1U);
    committed_ = true;
}

void fake_file_system::release_namespace_group(
  namespace_group& group) noexcept {
    for (const auto& change : group.changes) {
        if (!change) continue;
        --find_inode(change->parent)->history_references;
        if (change->before) --find_inode(*change->before)->history_references;
        if (change->after) --find_inode(*change->after)->history_references;
        history_name_bytes_ -= change->name.size();
    }
}

void fake_file_system::prune_namespace_history() {
    for (auto it = namespace_history_.begin();
         it != namespace_history_.end();) {
        bool synced = true;
        for (const auto& change : it->second.changes)
            if (
              change
              && std::get<directory_state>(find_inode(change->parent)->state)
                     .synced_sequence
                   < it->first)
                synced = false;
        if (!synced) {
            ++it;
            continue;
        }
        auto group = std::move(it->second);
        it = namespace_history_.erase(it);
        release_namespace_group(group);
        for (const auto& change : group.changes) {
            if (!change) continue;
            if (change->before) collect_unreachable(*change->before);
            if (change->after) collect_unreachable(*change->after);
            collect_unreachable(change->parent);
        }
    }
}

fake_file_system::prepared_directory_change::prepared_directory_change(
  fake_file_system& owner,
  fake_object_id directory_id,
  directory_state& directory,
  std::string name,
  std::optional<fake_object_id> replacement)
  : owner_(&owner)
  , directory_id_(directory_id)
  , directory_(&directory)
  , name_(std::move(name))
  , replacement_(replacement)
  , path_byte_delta_(directory_change_path_delta(directory, name_)) {
    // A sync in flight covers the directory as it is before this change.
    owner.copy_sync_covers(directory_id, directory);
    previous_visible_ = visible_child(*directory_, name_);
    const auto unsynced = directory_->unsynced.find(name_);
    had_unsynced_ = unsynced != directory_->unsynced.end();

    try {
        if (!had_unsynced_) {
            // The key is copied before the map changes. A B-tree map moves
            // its later values aside and then makes the new one in place; a
            // copy that fails there loses a value and leaves a hole.
            auto key = name_;
            const auto [position, inserted] = directory_->unsynced.try_emplace(
              std::move(key), replacement_);
            static_cast<void>(position);
            KWAQUE_INVARIANT(
              fake_directory_transaction_invariant,
              inserted,
              "directory delta placeholder was not inserted");
            inserted_unsynced_ = true;
        }
    } catch (...) {
        rollback();
        throw;
    }
}

fake_file_system::prepared_directory_change::~prepared_directory_change() {
    rollback();
}

fake_file_system::prepared_directory_change::prepared_directory_change(
  prepared_directory_change&& other) noexcept
  : owner_(std::exchange(other.owner_, nullptr))
  , directory_id_(other.directory_id_)
  , directory_(std::exchange(other.directory_, nullptr))
  , name_(std::move(other.name_))
  , replacement_(other.replacement_)
  , previous_visible_(other.previous_visible_)
  , had_unsynced_(other.had_unsynced_)
  , inserted_unsynced_(std::exchange(other.inserted_unsynced_, false))
  , committed_(std::exchange(other.committed_, true))
  , path_byte_delta_(other.path_byte_delta_) {}

fake_file_system::prepared_directory_change&
fake_file_system::prepared_directory_change::operator=(
  prepared_directory_change&& other) noexcept {
    if (this != &other) {
        rollback();
        owner_ = std::exchange(other.owner_, nullptr);
        directory_id_ = other.directory_id_;
        directory_ = std::exchange(other.directory_, nullptr);
        name_ = std::move(other.name_);
        replacement_ = other.replacement_;
        previous_visible_ = other.previous_visible_;
        had_unsynced_ = other.had_unsynced_;
        inserted_unsynced_ = std::exchange(other.inserted_unsynced_, false);
        committed_ = std::exchange(other.committed_, true);
        path_byte_delta_ = other.path_byte_delta_;
    }
    return *this;
}

void fake_file_system::prepared_directory_change::commit() noexcept {
    KWAQUE_INVARIANT(
      fake_directory_transaction_invariant,
      owner_ != nullptr && directory_ != nullptr && !committed_,
      "directory change committed twice");
    if (
      previous_visible_
      && (!replacement_ || *previous_visible_ != *replacement_)) {
        --owner_->find_inode(*previous_visible_)->visible_links;
    }
    if (
      replacement_
      && (!previous_visible_ || *previous_visible_ != *replacement_)) {
        ++owner_->find_inode(*replacement_)->visible_links;
    }
    directory_->unsynced.find(name_)->second = replacement_;
    owner_->apply_path_delta(path_byte_delta_);
    owner_->mark_dirty(*owner_->find_inode(directory_id_));
    ++owner_->namespace_changes_;
    committed_ = true;
}

void fake_file_system::prepared_directory_change::rollback() noexcept {
    if (committed_ || directory_ == nullptr) {
        return;
    }
    if (inserted_unsynced_) {
        directory_->unsynced.erase(name_);
        inserted_unsynced_ = false;
    }
}

runtime::result<void>
fake_file_system::validate_path_delta(std::int64_t delta) const noexcept {
    if (delta <= 0) {
        return {};
    }
    const auto added = static_cast<std::uint64_t>(delta);
    const auto maximum = config_.maximum_retained_path_bytes.value();
    if (
      retained_path_bytes_ + history_name_bytes_ > maximum - pending_path_bytes_
      || added > maximum - pending_path_bytes_ - retained_path_bytes_
                   - history_name_bytes_) {
        return runtime::failure(file_error(errc::resource_exhausted));
    }
    return {};
}

void fake_file_system::apply_path_delta(std::int64_t delta) noexcept {
    if (delta >= 0) {
        retained_path_bytes_ += static_cast<std::uint64_t>(delta);
    } else {
        const auto removed = static_cast<std::uint64_t>(-delta);
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          removed <= retained_path_bytes_,
          "fake namespace path accounting underflow");
        retained_path_bytes_ -= removed;
    }
}

runtime::result<void> fake_file_system::apply_directory_change(
  fake_object_id directory_id,
  directory_state& directory,
  std::string name,
  std::optional<fake_object_id> id) {
    std::optional<namespace_transaction> history;
    if (config_.crash_policy)
        history.emplace(
          *this,
          namespace_change{
            directory_id, name, visible_child(directory, name), id});
    const auto delta = directory_change_path_delta(directory, name);
    if (auto valid = validate_path_delta(delta); !valid) {
        return runtime::failure(valid.error());
    }
    prepared_directory_change change{
      *this, directory_id, directory, std::move(name), id};
    observe_file_effect(0);
    change.commit();
    if (history) history->commit();
    return {};
}

runtime::result<fake_object_id>
fake_file_system::create(const canonical_fake_path& path, fake_file_kind kind) {
    assert_current();
    if (object_ids_exhausted_) {
        return runtime::failure(file_error(errc::resource_exhausted));
    }
    // Its objects are its inodes, fixed in count when it is made: none left is
    // no space.
    if (objects_.size() >= config_.maximum_objects) {
        return runtime::failure(
          runtime::make_file_error(
            errc::resource_exhausted, runtime::file_failure_detail::no_space));
    }
    auto parent_id = lookup_parent(path);
    if (!parent_id) {
        return runtime::failure(parent_id.error());
    }
    auto* parent = find_inode(*parent_id);
    auto& children = std::get<directory_state>(parent->state);
    const auto& name = path.components().back();
    if (visible_child(children, name)) {
        return runtime::failure(file_error(errc::already_exists));
    }
    const fake_object_id id{next_object_id_};
    if (
      auto valid = validate_path_delta(
        directory_change_path_delta(children, name));
      !valid) {
        return runtime::failure(valid.error());
    }
    std::variant<regular_file_state, directory_state> state;
    if (kind == fake_file_kind::regular) {
        state.emplace<regular_file_state>();
    } else {
        state.emplace<directory_state>();
    }
    objects_.reserve(objects_.size() + 1U);
    const auto [position, inserted] = objects_.try_emplace(
      id.value(), std::make_unique<inode>(id, kind, std::move(state)));
    static_cast<void>(position);
    KWAQUE_INVARIANT(
      fake_directory_transaction_invariant,
      inserted,
      "new fake object ID was already present");
    try {
        if (
          auto linked = apply_directory_change(*parent_id, children, name, id);
          !linked) {
            objects_.erase(id.value());
            return runtime::failure(linked.error());
        }
    } catch (...) {
        objects_.erase(id.value());
        throw;
    }
    if (next_object_id_ == std::numeric_limits<std::uint64_t>::max()) {
        object_ids_exhausted_ = true;
    } else {
        ++next_object_id_;
    }
    return id;
}

runtime::result<void>
fake_file_system::remove(const canonical_fake_path& path, fake_file_kind kind) {
    assert_current();
    auto parent_id = lookup_parent(path);
    if (!parent_id) {
        return runtime::failure(parent_id.error());
    }
    auto* parent = find_inode(*parent_id);
    auto& children = std::get<directory_state>(parent->state);
    const auto& name = path.components().back();
    const auto found = visible_child(children, name);
    if (!found) {
        return runtime::failure(file_error(errc::not_found));
    }
    const auto target_id = *found;
    auto* target = find_inode(target_id);
    if (target->kind != kind) {
        return runtime::failure(file_error(
          kind == fake_file_kind::directory ? errc::not_a_directory
                                            : errc::is_a_directory));
    }
    if (
      kind == fake_file_kind::directory
      && !directory_visible_empty(std::get<directory_state>(target->state))) {
        return runtime::failure(file_error(errc::directory_not_empty));
    }
    if (
      auto unlinked = apply_directory_change(
        *parent_id, children, name, std::nullopt);
      !unlinked) {
        return runtime::failure(unlinked.error());
    }
    collect_unreachable(target_id);
    return {};
}

runtime::result<void> fake_file_system::rename(
  const canonical_fake_path& from,
  const canonical_fake_path& to,
  runtime::file_rename_policy policy) {
    assert_current();
    auto from_parent_id = lookup_parent(from);
    auto to_parent_id = lookup_parent(to);
    if (!from_parent_id) {
        return runtime::failure(from_parent_id.error());
    }
    if (!to_parent_id) {
        return runtime::failure(to_parent_id.error());
    }
    auto& from_directory = std::get<directory_state>(
      find_inode(*from_parent_id)->state);
    auto& to_directory = std::get<directory_state>(
      find_inode(*to_parent_id)->state);
    const auto& from_name = from.components().back();
    const auto& to_name = to.components().back();
    const auto source_position = visible_child(from_directory, from_name);
    if (!source_position) {
        return runtime::failure(file_error(errc::not_found));
    }
    const auto source_id = *source_position;
    if (
      policy == runtime::file_rename_policy::no_replace
      && visible_child(to_directory, to_name))
        return runtime::failure(file_error(errc::already_exists));
    if (from == to) {
        return {};
    }
    auto* source = find_inode(source_id);
    if (
      source->kind == fake_file_kind::directory
      && to.components().size() > from.components().size()
      && std::equal(
        from.components().begin(),
        from.components().end(),
        to.components().begin())) {
        return runtime::failure(file_error(errc::invalid_argument));
    }

    const auto target_position = visible_child(to_directory, to_name);
    std::optional<fake_object_id> replaced = target_position;
    if (target_position) {
        auto* target = find_inode(*target_position);
        if (target->kind != source->kind) {
            return runtime::failure(file_error(
              source->kind == fake_file_kind::directory
                ? errc::not_a_directory
                : errc::is_a_directory));
        }
        if (
          target->kind == fake_file_kind::directory
          && !directory_visible_empty(
            std::get<directory_state>(target->state))) {
            return runtime::failure(file_error(errc::directory_not_empty));
        }
    }

    std::optional<namespace_transaction> history;
    if (config_.crash_policy)
        history.emplace(
          *this,
          namespace_change{*from_parent_id, from_name, source_id, std::nullopt},
          namespace_change{*to_parent_id, to_name, target_position, source_id});
    const auto path_delta
      = directory_change_path_delta(from_directory, from_name)
        + directory_change_path_delta(to_directory, to_name);
    if (auto valid = validate_path_delta(path_delta); !valid) {
        return runtime::failure(valid.error());
    }
    prepared_directory_change remove_source{
      *this, *from_parent_id, from_directory, from_name, std::nullopt};
    prepared_directory_change add_destination{
      *this, *to_parent_id, to_directory, to_name, source_id};
    observe_file_effect(0);
    remove_source.commit();
    add_destination.commit();
    if (history) history->commit();
    if (replaced && *replaced != source_id) {
        collect_unreachable(*replaced);
    }
    return {};
}

runtime::result<void>
fake_file_system::sync_directory(const canonical_fake_path& path) {
    assert_current();
    auto selected_id = lookup(path);
    if (!selected_id) {
        return runtime::failure(selected_id.error());
    }
    return sync_directory(*selected_id);
}

runtime::result<void>
fake_file_system::sync_directory(fake_object_id selected_id) {
    assert_current();
    auto* selected = find_inode(selected_id);
    if (!selected) return runtime::failure(file_error(errc::not_found));
    if (selected->kind != fake_file_kind::directory)
        return runtime::failure(file_error(errc::not_a_directory));
    return apply_directory_sync(selected_id, nullptr);
}

std::optional<fake_file_system::directory_cover>
fake_file_system::cover_directory(fake_object_id id) const {
    const auto* selected = find_inode(id);
    if (selected == nullptr || selected->kind != fake_file_kind::directory)
        return std::nullopt;
    return directory_cover{
      .directory = id,
      .sequence = next_namespace_sequence_ - 1U,
      .changes = namespace_changes_};
}

runtime::result<void>
fake_file_system::sync_directory(const directory_cover& cover) {
    assert_current();
    // The operation's pending reference holds the directory from its
    // submission, and an object never changes kind.
    auto* selected = find_inode(cover.directory);
    KWAQUE_INVARIANT(
      fake_directory_transaction_invariant,
      selected != nullptr && selected->kind == fake_file_kind::directory,
      "a directory sync's cover lost its directory");
    const auto& state = std::get<directory_state>(selected->state);
    // A sync asked for later has already made all of it durable.
    if (cover.changes <= state.synced_changes) {
        observe_file_effect(0);
        return {};
    }
    return apply_directory_sync(cover.directory, &cover);
}

runtime::result<void> fake_file_system::apply_directory_sync(
  fake_object_id selected_id, const directory_cover* cover) {
    auto& state = std::get<directory_state>(find_inode(selected_id)->state);
    // With no cover, or one that holds no copy, the sync covers the directory's
    // whole volatile delta.
    const bool whole = cover == nullptr || !cover->copied;
    const auto& covered = whole ? state.unsynced : cover->unsynced;
    const auto sequence = cover != nullptr ? cover->sequence
                                           : next_namespace_sequence_ - 1U;
    const auto changes_covered = cover != nullptr ? cover->changes
                                                  : namespace_changes_;

    struct sync_change final {
        std::string name;
        std::optional<fake_object_id> replacement;
        std::optional<fake_object_id> previous;
        bool inserted{false};
        // Whether the name's volatile change is the one made durable: a
        // change applied after the cover was taken stays volatile.
        bool settled{true};
    };

    seastar::chunked_vector<sync_change> changes;
    changes.reserve(covered.size());
    seastar::chunked_vector<std::uint64_t> maybe_unreachable;
    maybe_unreachable.reserve(covered.size());
    std::int64_t path_delta = 0;
    for (const auto& [name, replacement] : covered) {
        const auto existing = state.durable.find(name);
        const std::optional<fake_object_id> previous
          = existing == state.durable.end()
              ? std::optional<fake_object_id>{}
              : std::optional<fake_object_id>{existing->second};
        const auto current = whole ? state.unsynced.end()
                                   : state.unsynced.find(name);
        const bool settled
          = whole
            || (current != state.unsynced.end() && current->second == replacement);
        if (previous && (!replacement || *previous != *replacement)) {
            maybe_unreachable.push_back(previous->value());
        }
        if (settled) path_delta -= static_cast<std::int64_t>(name.size());
        if (replacement && !previous) {
            path_delta += static_cast<std::int64_t>(name.size());
        } else if (!replacement && previous) {
            path_delta -= static_cast<std::int64_t>(name.size());
        }
        changes.push_back(
          sync_change{
            .name = name,
            .replacement = replacement,
            .previous = previous,
            .settled = settled,
          });
    }

    if (auto valid = validate_path_delta(path_delta); !valid) {
        return runtime::failure(valid.error());
    }
    std::size_t prepared = 0;
    try {
        for (; prepared < changes.size(); ++prepared) {
            auto& change = changes[prepared];
            if (change.replacement && !change.previous) {
                // Copied first, as in prepared_directory_change.
                auto key = change.name;
                const auto [position, inserted] = state.durable.try_emplace(
                  std::move(key), *change.replacement);
                static_cast<void>(position);
                KWAQUE_INVARIANT(
                  fake_directory_transaction_invariant,
                  inserted,
                  "durable directory placeholder was not inserted");
                change.inserted = true;
            }
        }
        observe_file_effect(0);
    } catch (...) {
        for (std::size_t index = 0; index < prepared; ++index) {
            if (changes[index].inserted) {
                state.durable.erase(changes[index].name);
            }
        }
        throw;
    }

    for (const auto& change : changes) {
        if (
          change.previous
          && (!change.replacement || *change.previous != *change.replacement)) {
            --find_inode(*change.previous)->durable_links;
        }
        if (
          change.replacement
          && (!change.previous || *change.previous != *change.replacement)) {
            ++find_inode(*change.replacement)->durable_links;
        }
        if (change.replacement) {
            state.durable.find(change.name)->second = *change.replacement;
        } else if (change.previous) {
            state.durable.erase(change.name);
        }
        if (!whole && change.settled) state.unsynced.erase(change.name);
    }
    if (whole) state.unsynced.clear();
    state.synced_sequence = std::max(state.synced_sequence, sequence);
    state.synced_changes = std::max(state.synced_changes, changes_covered);
    if (state.unsynced.empty()) clear_dirty(*find_inode(selected_id));
    apply_path_delta(path_delta);
    collect_unreachable_from(std::move(maybe_unreachable));
    if (config_.crash_policy) prune_namespace_history();
    return {};
}

template<typename Visitor>
runtime::result<void> fake_file_system::visit_directory(
  const canonical_fake_path& path, Visitor visitor) const {
    assert_current();
    auto selected = directory(path);
    if (!selected) return runtime::failure(selected.error());
    auto durable = (*selected)->durable.begin();
    auto changed = (*selected)->unsynced.begin();
    while (durable != (*selected)->durable.end()
           || changed != (*selected)->unsynced.end()) {
        const bool take_durable
          = changed == (*selected)->unsynced.end()
            || (durable != (*selected)->durable.end()
                && unsigned_name_less{}(durable->first, changed->first));
        const bool take_changed
          = durable == (*selected)->durable.end()
            || (changed != (*selected)->unsynced.end()
                && unsigned_name_less{}(changed->first, durable->first));
        std::string_view name;
        std::optional<fake_object_id> id;
        if (take_durable) {
            name = durable->first;
            id = durable->second;
            ++durable;
        } else if (take_changed) {
            name = changed->first;
            id = changed->second;
            ++changed;
        } else {
            name = changed->first;
            id = changed->second;
            ++durable;
            ++changed;
        }
        if (id) {
            auto visited = visitor(name, *id, find_inode(*id)->kind);
            if (!visited) return runtime::failure(visited.error());
        }
    }
    return {};
}

runtime::result<seastar::chunked_vector<fake_directory_entry>>
fake_file_system::list(const canonical_fake_path& path) const {
    seastar::chunked_vector<fake_directory_entry> entries;
    auto visited = visit_directory(
      path,
      [&](std::string_view name, fake_object_id id, fake_file_kind kind)
        -> runtime::result<void> {
          entries.push_back(fake_directory_entry{std::string{name}, id, kind});
          return {};
      });
    if (!visited) return runtime::failure(visited.error());
    return entries;
}

runtime::result<fake_file_system::regular_file_state*>
fake_file_system::regular_file(const canonical_fake_path& path) noexcept {
    auto id = lookup(path);
    if (!id) {
        return runtime::failure(id.error());
    }
    auto* selected = find_inode(*id);
    if (selected->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    return &std::get<regular_file_state>(selected->state);
}

runtime::result<const fake_file_system::regular_file_state*>
fake_file_system::regular_file(const canonical_fake_path& path) const noexcept {
    auto id = lookup(path);
    if (!id) {
        return runtime::failure(id.error());
    }
    const auto* selected = find_inode(*id);
    if (selected->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    return &std::get<regular_file_state>(selected->state);
}

runtime::result<fake_file_system::directory_state*>
fake_file_system::directory(const canonical_fake_path& path) noexcept {
    auto id = lookup(path);
    if (!id) {
        return runtime::failure(id.error());
    }
    auto* selected = find_inode(*id);
    if (selected->kind != fake_file_kind::directory) {
        return runtime::failure(file_error(errc::not_a_directory));
    }
    return &std::get<directory_state>(selected->state);
}

runtime::result<const fake_file_system::directory_state*>
fake_file_system::directory(const canonical_fake_path& path) const noexcept {
    auto id = lookup(path);
    if (!id) {
        return runtime::failure(id.error());
    }
    const auto* selected = find_inode(*id);
    if (selected->kind != fake_file_kind::directory) {
        return runtime::failure(file_error(errc::not_a_directory));
    }
    return &std::get<directory_state>(selected->state);
}

std::uint64_t
fake_file_system::retained_size(const regular_file_state& file) noexcept {
    return std::max(file.visible_size, file.durable_size);
}

runtime::result<void> fake_file_system::update_retained_capacity(
  std::uint64_t before, std::uint64_t after) noexcept {
    if (
      after > before
      && after - before
           > config_.logical_capacity.value() - retained_capacity_.value()) {
        return runtime::failure(
          runtime::make_file_error(
            errc::resource_exhausted, runtime::file_failure_detail::no_space));
    }
    retained_capacity_ = byte_count{
      retained_capacity_.value() - before + after};
    return {};
}

void fake_file_system::mark_dirty(inode& object) noexcept {
    if (object.crash_dirty) {
        return;
    }
    object.dirty_previous = 0;
    object.dirty_next = dirty_head_;
    if (dirty_head_ != 0) {
        find_inode(fake_object_id{dirty_head_})->dirty_previous
          = object.id.value();
    }
    dirty_head_ = object.id.value();
    object.crash_dirty = true;
}

void fake_file_system::clear_dirty(inode& object) noexcept {
    if (!object.crash_dirty) {
        return;
    }
    if (object.dirty_previous == 0) {
        dirty_head_ = object.dirty_next;
    } else {
        find_inode(fake_object_id{object.dirty_previous})->dirty_next
          = object.dirty_next;
    }
    if (object.dirty_next != 0) {
        find_inode(fake_object_id{object.dirty_next})->dirty_previous
          = object.dirty_previous;
    }
    object.crash_dirty = false;
    object.dirty_previous = 0;
    object.dirty_next = 0;
}

runtime::result<byte_count> fake_file_system::write(
  const canonical_fake_path& path,
  std::uint64_t position,
  std::span<const std::byte> bytes) {
    assert_current();
    auto id = lookup(path);
    if (!id) {
        return runtime::failure(id.error());
    }
    return write(*id, position, bytes);
}

runtime::result<byte_count> fake_file_system::write(
  fake_object_id id, std::uint64_t position, std::span<const std::byte> bytes) {
    assert_current();
    if (bytes.empty()) {
        return runtime::failure(file_error(errc::invalid_argument));
    }
    if (bytes.size() > std::numeric_limits<std::uint64_t>::max() - position) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    auto* object = find_inode(id);
    if (object == nullptr) {
        return runtime::failure(file_error(errc::not_found));
    }
    if (object->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    auto& file = std::get<regular_file_state>(object->state);
    const auto before = retained_size(file);
    const auto new_size = std::max(
      file.visible_size, position + static_cast<std::uint64_t>(bytes.size()));
    const auto after = std::max(new_size, file.durable_size);
    if (
      after > before
      && after - before
           > config_.logical_capacity.value() - retained_capacity_.value()) {
        return runtime::failure(
          runtime::make_file_error(
            errc::resource_exhausted, runtime::file_failure_detail::no_space));
    }

    struct page_update final {
        std::uint64_t index;
        page_pointer replacement;
        bool existed;
        bool inserted{false};
    };
    seastar::chunked_vector<page_update> updates;
    const auto first_page = position / fake_file_page_bytes;
    const auto final_page = (position + static_cast<std::uint64_t>(bytes.size())
                             - 1U)
                            / fake_file_page_bytes;
    updates.reserve(static_cast<std::size_t>(final_page - first_page + 1U));

    // A flush in flight covers the file as it is before this write.
    copy_covers(id, file);
    std::size_t copied = 0;
    for (auto page_index = first_page; page_index <= final_page; ++page_index) {
        page initial{};
        const auto existing = file.visible_pages.find(page_index);
        const bool existed = existing != file.visible_pages.end();
        if (existed) {
            initial = *existing->second.bytes;
        } else if (
          page_index < file.cleared_from_page.value_or(
            std::numeric_limits<std::uint64_t>::max())) {
            const auto durable = file.durable_pages.find(page_index);
            if (durable != file.durable_pages.end()) {
                initial = *durable->second.bytes;
            }
        }
        auto replacement = seastar::make_lw_shared<page>(std::move(initial));
        const auto page_start = page_index * fake_file_page_bytes;
        const auto begin = position > page_start
                             ? static_cast<std::size_t>(position - page_start)
                             : 0U;
        const auto count = std::min(
          fake_file_page_bytes - begin, bytes.size() - copied);
        std::memcpy(replacement->data() + begin, bytes.data() + copied, count);
        copied += count;
        page_pointer immutable = replacement;
        updates.push_back(
          page_update{
            .index = page_index,
            .replacement = std::move(immutable),
            .existed = existed,
          });
    }

    const auto stamp = file.changes + 1U;
    try {
        for (auto& update : updates) {
            if (update.existed) {
                continue;
            }
            const auto [position, inserted] = file.visible_pages.try_emplace(
              update.index,
              page_state{.bytes = update.replacement, .stamp = stamp});
            static_cast<void>(position);
            KWAQUE_INVARIANT(
              fake_storage_transaction_invariant,
              inserted,
              "new visible page was already present");
            update.inserted = true;
        }
        observe_file_effect(bytes.size());
    } catch (...) {
        for (const auto& update : updates) {
            if (update.inserted) {
                file.visible_pages.erase(update.index);
            }
        }
        throw;
    }

    static_cast<void>(update_retained_capacity(before, after));
    for (auto& update : updates) {
        if (!update.inserted) {
            auto& page = file.visible_pages.find(update.index)->second;
            page.bytes = std::move(update.replacement);
            page.stamp = stamp;
        }
    }
    file.changes = stamp;
    file.visible_size = new_size;
    mark_dirty(*object);
    return byte_count{static_cast<std::uint64_t>(bytes.size())};
}

runtime::result<byte_count> fake_file_system::read(
  const canonical_fake_path& path,
  std::uint64_t position,
  std::span<std::byte> destination) const noexcept {
    assert_current();
    auto id = lookup(path);
    if (!id) {
        return runtime::failure(id.error());
    }
    return read(*id, position, destination);
}

runtime::result<byte_count> fake_file_system::read(
  fake_object_id id,
  std::uint64_t position,
  std::span<std::byte> destination) const noexcept {
    assert_current();
    const auto* object = find_inode(id);
    if (object == nullptr) {
        return runtime::failure(file_error(errc::not_found));
    }
    if (object->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    const auto& file = std::get<regular_file_state>(object->state);
    if (position >= file.visible_size || destination.empty()) {
        return byte_count{};
    }
    const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(
      destination.size(), file.visible_size - position));
    std::size_t copied = 0;
    while (copied < count) {
        const auto at = position + copied;
        const auto page_index = at / fake_file_page_bytes;
        const auto page_offset = static_cast<std::size_t>(
          at % fake_file_page_bytes);
        const auto span = std::min(
          fake_file_page_bytes - page_offset, count - copied);
        const auto visible = file.visible_pages.find(page_index);
        const auto durable = file.durable_pages.find(page_index);
        if (visible != file.visible_pages.end()) {
            std::memcpy(
              destination.data() + copied,
              visible->second.bytes->data() + page_offset,
              span);
        } else if (
          page_index < file.cleared_from_page.value_or(
            std::numeric_limits<std::uint64_t>::max())
          && durable != file.durable_pages.end()) {
            std::memcpy(
              destination.data() + copied,
              durable->second.bytes->data() + page_offset,
              span);
        } else {
            std::fill_n(destination.data() + copied, span, std::byte{});
        }
        copied += span;
    }
    return byte_count{count};
}

runtime::result<void> fake_file_system::truncate(
  const canonical_fake_path& path, std::uint64_t size) {
    assert_current();
    auto id = lookup(path);
    if (!id) {
        return runtime::failure(id.error());
    }
    return truncate(*id, size);
}

runtime::result<void>
fake_file_system::truncate(fake_object_id id, std::uint64_t size) {
    auto prepared = prepare_truncate(id, size);
    if (!prepared) {
        return runtime::failure(prepared.error());
    }
    observe_file_effect(size);
    commit_truncate(std::move(*prepared));
    return {};
}

runtime::result<fake_file_system::prepared_truncate>
fake_file_system::prepare_truncate(fake_object_id id, std::uint64_t size) {
    assert_current();
    auto* object = find_inode(id);
    if (object == nullptr) {
        return runtime::failure(file_error(errc::not_found));
    }
    if (object->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    auto& file = std::get<regular_file_state>(object->state);
    const auto previous_size = file.visible_size;
    const auto before = retained_size(file);
    const auto after = std::max(size, file.durable_size);
    if (
      after > before
      && after - before
           > config_.logical_capacity.value() - retained_capacity_.value()) {
        return runtime::failure(
          runtime::make_file_error(
            errc::resource_exhausted, runtime::file_failure_detail::no_space));
    }

    // A flush in flight covers the file as it is before this truncation.
    if (size != previous_size) copy_covers(id, file);
    prepared_truncate prepared{
      .object = id,
      .size = size,
      .previous_size = previous_size,
      .retained_before = before,
      .retained_after = after,
      .kept_pages = page_count(size),
    };
    const auto tail_bytes = static_cast<std::size_t>(
      size % fake_file_page_bytes);
    if (size < file.visible_size && tail_bytes != 0) {
        const auto tail_index = prepared.kept_pages - 1U;
        page replacement{};
        const auto visible = file.visible_pages.find(tail_index);
        if (visible != file.visible_pages.end()) {
            replacement = *visible->second.bytes;
        } else if (
          tail_index < file.cleared_from_page.value_or(
            std::numeric_limits<std::uint64_t>::max())) {
            const auto durable = file.durable_pages.find(tail_index);
            if (durable != file.durable_pages.end()) {
                replacement = *durable->second.bytes;
            }
        }
        std::fill(
          replacement.begin() + static_cast<std::ptrdiff_t>(tail_bytes),
          replacement.end(),
          std::byte{});
        auto mutable_tail = seastar::make_lw_shared<page>(
          std::move(replacement));
        page_pointer immutable_tail = mutable_tail;
        prepared.tail = std::move(immutable_tail);
        if (visible == file.visible_pages.end()) {
            visible_page_map staged;
            staged.try_emplace(
              tail_index, page_state{.bytes = std::move(*prepared.tail)});
            prepared.tail.reset();
            prepared.tail_node = staged.extract(staged.begin());
        }
    }

    return prepared;
}

void fake_file_system::commit_truncate(prepared_truncate prepared) noexcept {
    assert_current();
    auto* object = find_inode(prepared.object);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      object != nullptr && object->kind == fake_file_kind::regular,
      "prepared truncate lost its regular file");
    auto& file = std::get<regular_file_state>(object->state);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      file.visible_size == prepared.previous_size
        && retained_size(file) == prepared.retained_before,
      "prepared truncate observed intervening file state");
    const bool changed = prepared.size != prepared.previous_size;
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      !changed || file.uncopied_covers == 0,
      "truncate committed under an uncopied flush cover");
    const auto stamp = file.changes + (changed ? 1U : 0U);

    if (!prepared.tail_node.empty()) {
        prepared.tail_node.mapped().stamp = stamp;
        auto inserted = file.visible_pages.insert(
          std::move(prepared.tail_node));
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          inserted.inserted,
          "truncate tail override was already present");
    }

    const auto retained = update_retained_capacity(
      prepared.retained_before, prepared.retained_after);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      retained.has_value(),
      "prepared truncate lost retained-capacity admission");
    if (prepared.size < file.visible_size) {
        file.visible_pages.erase(
          file.visible_pages.lower_bound(prepared.kept_pages),
          file.visible_pages.end());
        file.cleared_from_page = std::min(
          file.cleared_from_page.value_or(prepared.kept_pages),
          prepared.kept_pages);
        if (prepared.tail) {
            const auto tail_index = prepared.kept_pages - 1U;
            const auto found = file.visible_pages.find(tail_index);
            KWAQUE_INVARIANT(
              fake_storage_transaction_invariant,
              found != file.visible_pages.end(),
              "truncate tail override disappeared before commit");
            found->second.bytes = std::move(*prepared.tail);
            found->second.stamp = stamp;
        }
    }
    file.visible_size = prepared.size;
    if (changed) {
        file.changes = stamp;
        mark_dirty(*object);
    }
}

runtime::result<void> fake_file_system::flush(const canonical_fake_path& path) {
    assert_current();
    auto id = lookup(path);
    if (!id) {
        return runtime::failure(id.error());
    }
    return flush(*id, std::nullopt);
}

template<typename Pages, typename Skip>
void fake_file_system::stage_durable_pages(
  regular_file_state& file, const Pages& pages, Skip skip) {
    seastar::chunked_vector<std::uint64_t> inserted_pages;
    if constexpr (std::ranges::sized_range<const Pages>)
        inserted_pages.reserve(std::ranges::size(pages));
    try {
        for (const auto& [page_index, page] : pages) {
            if (
              skip(page_index, page) || file.durable_pages.contains(page_index))
                continue;
            const auto [position, inserted] = file.durable_pages.try_emplace(
              page_index, page);
            static_cast<void>(position);
            KWAQUE_INVARIANT(
              fake_storage_transaction_invariant,
              inserted,
              "new durable page was already present");
            try {
                inserted_pages.push_back(page_index);
            } catch (...) {
                file.durable_pages.erase(page_index);
                throw;
            }
        }
        observe_file_effect(0);
    } catch (...) {
        for (const auto page_index : inserted_pages) {
            file.durable_pages.erase(page_index);
        }
        throw;
    }
}

runtime::result<void>
fake_file_system::flush(fake_object_id id, std::optional<page_range> kept) {
    assert_current();
    auto* object = find_inode(id);
    if (object == nullptr) {
        return runtime::failure(file_error(errc::not_found));
    }
    if (object->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    auto& file = std::get<regular_file_state>(object->state);
    const auto lost = [&file,
                       kept](std::uint64_t index, const page_state& visible) {
        return (!kept || index < kept->first || index > kept->last)
               && forgotten(file, visible);
    };
    const auto before = retained_size(file);
    stage_durable_pages(file, file.visible_pages, lost);

    // A durable truncation drops what it cut: every durable page past the
    // cut but one a volatile write made durable here.
    if (file.cleared_from_page) {
        for (auto current = file.durable_pages.begin();
             current != file.durable_pages.end();) {
            const auto visible = file.visible_pages.find(current->first);
            if (
              current->first >= *file.cleared_from_page
              && (visible == file.visible_pages.end()
                  || lost(visible->first, visible->second))) {
                current = file.durable_pages.erase(current);
            } else {
                ++current;
            }
        }
    }
    // Forgotten pages stay volatile: readable, never durable.
    for (auto visible = file.visible_pages.begin();
         visible != file.visible_pages.end();) {
        if (lost(visible->first, visible->second)) {
            ++visible;
            continue;
        }
        file.durable_pages.find(visible->first)->second = visible->second;
        visible = file.visible_pages.erase(visible);
    }
    file.durable_size = file.visible_size;
    file.durable_size_stamp = file.changes;
    file.cleared_from_page.reset();
    if (file.visible_pages.empty()) clear_dirty(*object);
    static_cast<void>(update_retained_capacity(before, retained_size(file)));
    return {};
}

runtime::result<void>
fake_file_system::flush(fake_object_id id, const flush_cover& cover) {
    assert_current();
    auto* object = find_inode(id);
    if (object == nullptr) {
        return runtime::failure(file_error(errc::not_found));
    }
    if (object->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    auto& file = std::get<regular_file_state>(object->state);
    // Nothing was applied since it was asked for: it covers everything.
    if (file.changes == cover.changes) return flush(id, std::nullopt);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      cover.copied,
      "a flush cover was not copied before its file changed");
    // The size it covers, unless a flush asked for later already made a
    // size durable; a synchronized write that grew the durable size since
    // keeps it. Under revert, a flush that failed and took back every change
    // this one covers took back their size too: this one makes none durable.
    const bool sized = cover.changes > file.durable_size_stamp
                       && !(
                         config_.failed_flush == fake_failed_flush::revert
                         && cover.changes <= file.forgotten_through);
    const auto size = !sized ? file.durable_size
                      : file.durable_grown_stamp > cover.changes
                        ? std::max(cover.size, file.durable_size)
                        : cover.size;
    const auto covered = [&file](const page_state& page) {
        return !forgotten(file, page);
    };
    const auto before = retained_size(file);
    const auto after = std::max(file.visible_size, size);
    if (
      after > before
      && after - before
           > config_.logical_capacity.value() - retained_capacity_.value()) {
        return runtime::failure(
          runtime::make_file_error(
            errc::resource_exhausted, runtime::file_failure_detail::no_space));
    }
    stage_durable_pages(
      file, cover.pages, [&covered](std::uint64_t, const page_state& page) {
          return !covered(page);
      });
    // A covered truncation drops what it cut and no later write made
    // durable, but the pages this flush makes durable.
    if (cover.cleared_from_page) {
        for (auto current = file.durable_pages.begin();
             current != file.durable_pages.end();) {
            const auto page = cover.pages.find(current->first);
            if (
              current->first >= *cover.cleared_from_page
              && current->second.stamp <= cover.changes
              && (page == cover.pages.end() || !covered(page->second))) {
                current = file.durable_pages.erase(current);
            } else {
                ++current;
            }
        }
    }
    // Covered bytes replace older durable bytes, never newer ones.
    for (const auto& [page_index, page] : cover.pages) {
        if (!covered(page)) continue;
        auto& durable = file.durable_pages.find(page_index)->second;
        if (durable.stamp <= page.stamp) durable = page;
    }
    if (sized) {
        file.durable_size = size;
        file.durable_size_stamp = cover.changes;
    }
    // What was applied later stays volatile: reads still find it first.
    static_cast<void>(update_retained_capacity(before, retained_size(file)));
    return {};
}

runtime::result<void> fake_file_system::flush_written(
  fake_object_id id, std::uint64_t position, std::uint64_t length) {
    assert_current();
    if (length == 0) {
        return {};
    }
    if (length > std::numeric_limits<std::uint64_t>::max() - position) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    auto* object = find_inode(id);
    if (object == nullptr) {
        return runtime::failure(file_error(errc::not_found));
    }
    if (object->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    auto& file = std::get<regular_file_state>(object->state);
    const auto first_page = position / fake_file_page_bytes;
    const auto final_page = (position + length - 1U) / fake_file_page_bytes;
    // A pending truncation commits with the metadata that makes this data
    // readable. This write's own pages are durable even if a failed flush
    // forgot the rest.
    if (file.cleared_from_page) {
        return flush(id, page_range{.first = first_page, .last = final_page});
    }
    const std::ranges::subrange written{
      file.visible_pages.lower_bound(first_page),
      file.visible_pages.upper_bound(final_page)};
    stage_durable_pages(
      file, written, [](std::uint64_t, const page_state&) { return false; });
    for (auto visible = written.begin(); visible != written.end();) {
        file.durable_pages.find(visible->first)->second = visible->second;
        visible = file.visible_pages.erase(visible);
    }
    if (
      const auto reached = std::min(file.visible_size, position + length);
      reached > file.durable_size) {
        file.durable_size = reached;
        file.durable_grown_stamp = file.changes;
    }
    if (file.visible_pages.empty() && file.durable_size == file.visible_size) {
        clear_dirty(*object);
    }
    return {};
}

void fake_file_system::copy_covers(
  fake_object_id id, regular_file_state& file) {
    if (file.uncopied_covers == 0) return;
    pending_.copy_keys(pending_ids_);
    for (const auto value : pending_ids_) {
        auto* operation = pending_.find_any(value);
        if (
          operation == nullptr || operation->kind != pending_kind::flush
          || operation->object != id)
            continue;
        auto* io = std::get_if<native_io_operation>(&operation->payload);
        if (io == nullptr || !io->cover || io->cover->copied) continue;
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          io->cover->changes == file.changes,
          "uncopied flush cover outlived a change to its file");
        io->cover->pages = file.visible_pages;
        io->cover->copied = true;
        --file.uncopied_covers;
    }
}

void fake_file_system::copy_sync_covers(
  fake_object_id id, directory_state& directory) {
    if (directory.uncopied_covers == 0) return;
    pending_.copy_keys(pending_ids_);
    for (const auto value : pending_ids_) {
        auto* operation = pending_.find_any(value);
        auto* metadata = operation == nullptr ? nullptr
                                              : std::get_if<metadata_operation>(
                                                  &operation->payload);
        if (
          metadata == nullptr || !metadata->sync_cover
          || metadata->sync_cover->copied
          || metadata->sync_cover->directory != id)
            continue;
        auto& cover = *metadata->sync_cover;
        cover.unsynced = directory.unsynced;
        cover.copied = true;
        --directory.uncopied_covers;
        // The sync holds what its cover names until it finishes: it may make
        // a name durable whose volatile link is gone by then.
        for (const auto& [name, child] : cover.unsynced) {
            static_cast<void>(name);
            if (child) ++find_inode(*child)->pending_references;
        }
    }
}

void fake_file_system::forget_failed_flush(
  const pending_operation& operation) noexcept {
    if (config_.failed_flush == fake_failed_flush::retain) return;
    if (config_.failed_flush != fake_failed_flush::forget_device) {
        auto* object = operation.object ? find_inode(*operation.object)
                                        : nullptr;
        if (object == nullptr || object->kind != fake_file_kind::regular)
            return;
        auto& file = std::get<regular_file_state>(object->state);
        // The writes it covered: those applied when it was asked for.
        const auto* io = std::get_if<native_io_operation>(&operation.payload);
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          io != nullptr && io->cover.has_value(),
          "a flush of a regular file has no cover");
        file.forgotten_through = std::max(
          file.forgotten_through, io->cover->changes);
        if (config_.failed_flush == fake_failed_flush::revert)
            revert_forgotten(*object, file);
        return;
    }
    // The device lost every write it held and had not made durable. A file
    // with no volatile state is clean, so the dirty list holds every one.
    for (auto id = dirty_head_; id != 0;) {
        auto& object = *find_inode(fake_object_id{id});
        id = object.dirty_next;
        if (object.kind != fake_file_kind::regular) continue;
        auto& file = std::get<regular_file_state>(object.state);
        file.forgotten_through = file.changes;
    }
}

void fake_file_system::revert_forgotten(
  inode& object, regular_file_state& file) noexcept {
    // Every forgotten page reads back as its durable content. The change count
    // stays, so an uncopied cover in flight covers what it covered before.
    for (auto at = file.visible_pages.begin();
         at != file.visible_pages.end();) {
        if (forgotten(file, at->second))
            at = file.visible_pages.erase(at);
        else
            ++at;
    }
    // A file whose every change the failed flush covered is its durable
    // state again, its size and any truncation it had pending included.
    if (file.changes > file.forgotten_through || !file.visible_pages.empty())
        return;
    const auto before = retained_size(file);
    file.visible_size = file.durable_size;
    file.cleared_from_page.reset();
    static_cast<void>(update_retained_capacity(before, retained_size(file)));
    clear_dirty(object);
}

runtime::result<void>
fake_file_system::prepare_selective_crash(fake_operation_id active) {
    if (crash_ || crash_epoch_ == UINT64_MAX)
        return runtime::failure(file_error(errc::out_of_range));
    const auto& policy = *config_.crash_policy;
    auto state = std::make_unique<crash_state>(active, crash_epoch_ + 1U);
    state->charge(16_KiB, policy.maximum_scratch_bytes.value());
    // Writes the device is still taking: a crash may leave any of their
    // granules. One that carries an injected fault other than a tear or
    // corruption, or would not fit the device, does not count.
    pending_.copy_keys(pending_ids_);
    std::ranges::sort(pending_ids_);
    std::uint64_t growth = 0;
    std::uint64_t in_flight_pages = 0;
    for (const auto value : pending_ids_) {
        auto* operation = pending_.find_any(value);
        if (operation == nullptr || operation->kind != pending_kind::write)
            continue;
        const auto action = operation->fault.action();
        const bool own
          = action == runtime::fault_action::none
            || (value == active.value() && action == runtime::fault_action::crash);
        if (
          !own && action != runtime::fault_action::torn_write
          && action != runtime::fault_action::corrupt)
            continue;
        auto* io = std::get_if<native_io_operation>(&operation->payload);
        const auto* target = operation->object ? find_inode(*operation->object)
                                               : nullptr;
        if (
          io == nullptr || target == nullptr
          || target->kind != fake_file_kind::regular
          || io->generation != generation_ || io->snapshot.size() == 0)
            continue;
        const auto& file = std::get<regular_file_state>(target->state);
        auto bytes = action == runtime::fault_action::torn_write
                       ? io->snapshot.share(
                           0, static_cast<std::size_t>(operation->fault_a))
                       : io->snapshot.share();
        const auto end = io->position + bytes.size();
        const auto extra = end > retained_size(file) ? end - retained_size(file)
                                                     : 0U;
        if (
          extra > config_.logical_capacity.value() - retained_capacity_.value()
                    - growth)
            continue;
        // The bit a corrupting fault flips, or, for a write with no fault of
        // its own, one the crash flips by its chance.
        const storage_fault_context at{
          .scope = config_.device_scope << 8U,
          .object = operation->object->value(),
          .generation = generation_,
          .position = io->position,
          .epoch = state->epoch};
        std::optional<std::uint64_t> flipped;
        if (action == runtime::fault_action::corrupt)
            flipped = operation->fault_a * 8U + operation->fault_b;
        else if (
          own
          && storage_survives(
            faults_->master_seed(),
            {.scope = at.scope | 0x85U,
             .object = at.object,
             .generation = at.generation,
             .position = at.position,
             .epoch = at.epoch},
            policy.corrupt_percent))
            flipped = storage_draw(
              faults_->master_seed(),
              {.scope = at.scope | 0x86U,
               .object = at.object,
               .generation = at.generation,
               .position = at.position,
               .epoch = at.epoch},
              bytes.size() * 8U);
        if (flipped) {
            state->charge(bytes.size(), policy.maximum_scratch_bytes.value());
            auto copied = seastar::temporary_buffer<char>(
              bytes.get(), bytes.size());
            copied.get_write()[*flipped / 8U] ^= static_cast<char>(
              1U << (*flipped % 8U));
            bytes = std::move(copied);
        }
        growth += extra;
        in_flight_pages += page_count(bytes.size()) + 1U;
        state->charge(
          sizeof(crash_state::in_flight_write) + 64U,
          policy.maximum_scratch_bytes.value());
        state->in_flight.push_back(
          {*operation->object, io->position, std::move(bytes)});
    }
    // Every page a crash walks: the retained ones, one an object, those the
    // writes in flight lay and those between a file's end and a write in
    // flight past it.
    const auto pages = retained_capacity_.value() / fake_file_page_bytes
                       + objects_.size() + 1U + in_flight_pages
                       + growth / fake_file_page_bytes;
    const auto work = pages
                        * (fake_file_page_bytes / policy.granule_bytes + 16U)
                      + (objects_.size() + retained_path_bytes_
                         + history_name_bytes_ + namespace_history_.size())
                          * 16U
                      + 512U;
    const auto continuations = work / 64U + 32U;
    if (
      continuations > UINT32_MAX / 2U
      || continuations + scheduler_->limits().pending_events() + 1U
           > scheduler_->limits().total_events()
               - scheduler_->executed_events())
        return runtime::failure(file_error(errc::resource_exhausted));
    auto ids = scheduler_->reserve_event_id(continuations);
    auto slot = scheduler_->reserve_event_slot();
    auto work_trace = scheduler_->reserve_trace(
      {.kind = trace_event_kind::filesystem, .stable_id = active.value()},
      static_cast<std::uint32_t>(continuations));
    const auto digest = storage_digest_fields(codec::sha256_digest{});
    auto selection = scheduler_->reserve_effect(
      {.kind = trace_event_kind::filesystem,
       .stable_id = active.value(),
       .effect = trace_action::crash_selection},
      digest);
    auto applied = scheduler_->reserve_effect(
      {.kind = trace_event_kind::filesystem,
       .stable_id = active.value(),
       .effect = trace_action::crash_completed});
    if (!ids || !slot || !work_trace || !selection || !applied) {
        return runtime::failure(
          !ids          ? ids.error()
          : !slot       ? slot.error()
          : !work_trace ? work_trace.error()
          : !selection  ? selection.error()
                        : applied.error());
    }
    state->work_ids = std::move(*ids);
    state->work_slot = std::move(*slot);
    state->work_trace = std::move(*work_trace);
    state->selection_trace = std::move(*selection);
    state->applied_trace = std::move(*applied);
    crash_ = std::move(state);
    return {};
}

seastar::future<runtime::result<void>>
fake_file_system::run_selective_crash(fake_operation_id active) {
    auto& state = *crash_;
    const auto policy = *config_.crash_policy;
    const auto original_generation = generation_;
    auto check = [&] {
        if (state.exception) std::rethrow_exception(state.exception);
        if (state.failure)
            throw runtime::detail::file_operation_exception{*state.failure};
        if (scheduler_->trace_failed())
            throw runtime::detail::file_operation_exception{
              *scheduler_->trace_failure()};
        if (state_ == fake_file_system_state::stopping)
            throw runtime::detail::file_operation_exception{
              file_error(errc::aborted)};
    };
    auto pause = [&state] { return (++state.work % 64U) == 0; };
    try {
        check();
        codec::sha256_hasher hash;
        auto word = [&hash](std::uint64_t value) {
            std::array<std::uint8_t, 8> encoded{};
            for (std::size_t i = 0; i < 8; ++i)
                encoded[i] = static_cast<std::uint8_t>(value >> (i * 8U));
            hash.update(encoded.data(), encoded.size());
        };
        word(config_.device_scope);
        word(original_generation);
        word(state.epoch);
        word(policy.data_percent);
        word(policy.eof_percent);
        word(policy.namespace_percent);
        word(policy.corrupt_percent);
        word(policy.granule_bytes);
        word(policy.namespace_survivors.has_value());
        word(policy.namespace_survivors.value_or(0));
        auto required = [&](std::uint64_t object) {
            if (!state.required.contains(object)) {
                state.charge(128, policy.maximum_scratch_bytes.value());
                state.required.insert(object);
            }
        };
        // Undo selected mutation groups in reverse order. A retained group
        // requires the preceding prefix on every participating directory/inode.
        auto position = namespace_history_.size();
        for (auto& group : std::views::reverse(namespace_history_)) {
            check();
            --position;
            bool keep = policy.namespace_survivors
                          ? position < 64U
                              && ((*policy.namespace_survivors >> position)
                                  & 1U)
                                   != 0
                          : storage_survives(
                              faults_->master_seed(),
                              {(config_.device_scope << 8U) | 0x82U,
                               group.first,
                               original_generation,
                               0,
                               state.epoch},
                              policy.namespace_percent);
            for (const auto& change : group.second.changes) {
                if (!change) continue;
                const auto& directory = std::get<directory_state>(
                  find_inode(change->parent)->state);
                keep |= directory.synced_sequence >= group.first
                  || state.required_names.contains({change->parent.value(), change->name})
                  || state.empty_dependencies.contains(change->parent.value())
                  || (change->before && state.required.contains(change->before->value()))
                  || (change->after && state.required.contains(change->after->value()));
            }
            word(group.first);
            word(keep);
            for (const auto& change : group.second.changes) {
                if (!change) continue;
                word(change->parent.value());
                word(change->name.size());
                hash.update(change->name.data(), change->name.size());
                word(change->before ? change->before->value() : 0U);
                word(change->after ? change->after->value() : 0U);
                if (keep) {
                    required(change->parent.value());
                    if (!state.required_names.contains(
                          {change->parent.value(), change->name})) {
                        state.charge(
                          256U + 2U * change->name.size(),
                          policy.maximum_scratch_bytes.value());
                        state.required_names.emplace(
                          change->parent.value(), change->name);
                    }
                    if (change->before) required(change->before->value());
                    if (change->after) required(change->after->value());
                    if (
                      change->before
                      && find_inode(*change->before)->kind
                           == fake_file_kind::directory) {
                        const bool moved = std::ranges::any_of(
                          group.second.changes, [&](const auto& member) {
                              return member && member->after == change->before;
                          });
                        if (
                          !moved
                          && !state.empty_dependencies.contains(
                            change->before->value())) {
                            state.charge(
                              128U, policy.maximum_scratch_bytes.value());
                            state.empty_dependencies.insert(
                              change->before->value());
                        }
                    }
                } else {
                    state.charge(
                      256U + change->name.size() * 2U,
                      policy.maximum_scratch_bytes.value());
                    state.overrides.insert_or_assign(
                      {change->parent.value(), change->name}, change->before);
                }
            }
            if (pause()) co_await crash_pause{*this};
        }
        // Files a write in flight reaches are visited as dirty ones are.
        for (const auto& write : state.in_flight) {
            check();
            auto* target = find_inode(write.object);
            if (target == nullptr || target->crash_dirty) continue;
            state.charge(16U, policy.maximum_scratch_bytes.value());
            state.marked.push_back(write.object.value());
            mark_dirty(*target);
        }
        // Retain synced backing; overlay selected current granules. No dense
        // file/store clone is made, and unchanged/full surviving pages alias.
        for (auto object_id = dirty_head_; object_id != 0;) {
            check();
            auto& object = *find_inode(fake_object_id{object_id});
            object_id = object.dirty_next;
            if (object.kind == fake_file_kind::directory) {
                auto& directory = std::get<directory_state>(object.state);
                for (const auto& [name, visible] : directory.unsynced) {
                    check();
                    auto replacement = state.overrides.find(
                      {object.id.value(), name});
                    const auto chosen = replacement == state.overrides.end()
                                          ? visible
                                          : replacement->second;
                    const auto previous = directory.durable.find(name);
                    const auto before = previous == directory.durable.end()
                                          ? std::optional<fake_object_id>{}
                                          : std::optional<fake_object_id>{
                                              previous->second};
                    state.charge(
                      2U * sizeof(crash_state::name_change) + name.size() * 2U
                        + 128U,
                      policy.maximum_scratch_bytes.value());
                    state.names.push_back(
                      {object.id, name, before, visible, chosen});
                    auto& staged = state.names.back();
                    if (chosen && !before) {
                        std::string key{name};
                        directory.durable.try_emplace(std::move(key), *chosen);
                        staged.inserted = true;
                    }
                    word(object.id.value());
                    word(name.size());
                    hash.update(name.data(), name.size());
                    word(chosen ? chosen->value() : 0U);
                    if (pause()) co_await crash_pause{*this};
                }
                continue;
            }
            auto& file = std::get<regular_file_state>(object.state);
            // A write in flight is laid over the file as if the device had
            // taken it without answering.
            std::uint64_t in_flight_end = 0;
            for (const auto& write : state.in_flight)
                if (write.object == object.id)
                    in_flight_end = std::max<std::uint64_t>(
                      in_flight_end, write.position + write.bytes.size());
            const auto visible_end = std::max(file.visible_size, in_flight_end);
            const auto reached = [&state, &object](std::uint64_t index) {
                const auto base = index * fake_file_page_bytes;
                return std::ranges::any_of(
                  state.in_flight, [&object, base](const auto& write) {
                      return write.object == object.id
                             && write.position < base + fake_file_page_bytes
                             && base < write.position + write.bytes.size();
                  });
            };
            const bool eof = storage_survives(
              faults_->master_seed(),
              {(config_.device_scope << 8U) | 0x81U,
               object.id.value(),
               original_generation,
               0,
               state.epoch},
              policy.eof_percent);
            auto size = eof ? visible_end : file.durable_size;
            // Or an end the unsynced writes reached on the way: each granule
            // boundary past the synced end survives while its own draw keeps
            // it.
            if (!eof && policy.eof_percent != 0)
                for (auto end = (file.durable_size / policy.granule_bytes + 1U)
                                * policy.granule_bytes;
                     end < visible_end;
                     end += policy.granule_bytes) {
                    if (!storage_survives(
                          faults_->master_seed(),
                          {(config_.device_scope << 8U) | 0x84U,
                           object.id.value(),
                           original_generation,
                           end,
                           state.epoch},
                          policy.eof_percent))
                        break;
                    size = end;
                }
            state.charge(
              2U * sizeof(crash_state::file_change),
              policy.maximum_scratch_bytes.value());
            state.files.push_back({object.id, size});
            word(object.id.value());
            word(file.durable_size);
            word(file.visible_size);
            word(in_flight_end);
            word(size);
            // Numeric page order is independent of hash capacity and allocation
            // history.
            for (std::uint64_t index = 0;
                 index < page_count(std::max(retained_size(file), visible_end));
                 ++index) {
                check();
                const bool overlaid = in_flight_end != 0 && reached(index);
                if (
                  !file.visible_pages.contains(index)
                  && !file.durable_pages.contains(index) && !overlaid) {
                    if (pause()) co_await crash_pause{*this};
                    continue;
                }
                const auto old = file.durable_pages.find(index);
                const page_pointer old_page = old == file.durable_pages.end()
                                                ? page_pointer{}
                                                : old->second.bytes;
                page_pointer chosen;
                if (index < page_count(size)) {
                    page mixed{};
                    if (old_page) mixed = *old_page;
                    // A forgotten page is what the device held before it.
                    const auto current = file.visible_pages.find(index);
                    page_pointer current_page
                      = current != file.visible_pages.end()
                            && !forgotten(file, current->second)
                          ? current->second.bytes
                        : index < file.cleared_from_page.value_or(UINT64_MAX)
                          ? old_page
                          : page_pointer{};
                    const auto base = index * fake_file_page_bytes;
                    if (overlaid) {
                        page laid{};
                        if (current_page) laid = *current_page;
                        for (const auto& write : state.in_flight) {
                            if (write.object != object.id) continue;
                            const auto from = std::max<std::uint64_t>(
                              write.position, base);
                            const auto to = std::min<std::uint64_t>(
                              write.position + write.bytes.size(),
                              base + fake_file_page_bytes);
                            if (from >= to) continue;
                            std::memcpy(
                              laid.data() + (from - base),
                              write.bytes.get() + (from - write.position),
                              static_cast<std::size_t>(to - from));
                        }
                        state.charge(
                          8_KiB, policy.maximum_scratch_bytes.value());
                        current_page = seastar::make_lw_shared<page>(
                          std::move(laid));
                    }
                    for (std::size_t at = 0; at < fake_file_page_bytes;
                         at += policy.granule_bytes) {
                        const auto end = std::min<std::uint64_t>(
                          base + at + policy.granule_bytes, visible_end);
                        if (base + at < end) {
                            const bool keep = storage_survives(
                              faults_->master_seed(),
                              {(config_.device_scope << 8U) | 0x80U,
                               object.id.value(),
                               original_generation,
                               base + at,
                               state.epoch},
                              policy.data_percent);
                            word(object.id.value());
                            word(base + at);
                            word(keep);
                            if (keep) {
                                const auto bytes = static_cast<std::size_t>(
                                  end - base - at);
                                if (current_page)
                                    std::copy_n(
                                      current_page->begin()
                                        + static_cast<std::ptrdiff_t>(at),
                                      bytes,
                                      mixed.begin()
                                        + static_cast<std::ptrdiff_t>(at));
                                else
                                    std::fill_n(
                                      mixed.begin()
                                        + static_cast<std::ptrdiff_t>(at),
                                      bytes,
                                      std::byte{});
                            }
                        }
                        if (pause()) {
                            co_await crash_pause{*this};
                            check();
                        }
                    }
                    if (size < base + fake_file_page_bytes)
                        std::fill(
                          mixed.begin()
                            + static_cast<std::ptrdiff_t>(size - base),
                          mixed.end(),
                          std::byte{});
                    if (old_page && mixed == *old_page)
                        chosen = old_page;
                    else if (current_page && mixed == *current_page)
                        chosen = current_page;
                    else if (std::ranges::any_of(mixed, [](std::byte value) {
                                 return value != std::byte{};
                             })) {
                        state.charge(
                          8_KiB, policy.maximum_scratch_bytes.value());
                        chosen = seastar::make_lw_shared<page>(
                          std::move(mixed));
                    }
                }
                if (chosen != old_page) {
                    state.charge(
                      2U * sizeof(crash_state::page_change) + 128U,
                      policy.maximum_scratch_bytes.value());
                    state.pages.push_back({object.id, index, chosen});
                    auto& staged = state.pages.back();
                    if (chosen && !old_page) {
                        // Hidden by the crashing admission gate; rollback
                        // removes every prepared insertion before
                        // reopening.
                        file.durable_pages.try_emplace(
                          index, page_state{chosen});
                        staged.inserted = true;
                    }
                    word(object.id.value());
                    word(index);
                    word(static_cast<bool>(chosen));
                    if (chosen) hash.update(chosen->data(), chosen->size());
                }
                if (pause()) co_await crash_pause{*this};
            }
        }
        check();
        const auto digest = storage_digest_fields(std::move(hash).final());
        auto selected = scheduler_->observe_effect(
          {.kind = trace_event_kind::filesystem,
           .stable_id = active.value(),
           .coordinate_a = state.epoch,
           .coordinate_b = state.pages.size(),
           .value = state.names.size(),
           .effect = trace_action::crash_selection},
          digest,
          state.selection_trace);
        if (!selected)
            throw runtime::detail::file_operation_exception{selected.error()};
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          generation_ == original_generation,
          "crash selection lost its file generation");
        state.committed = true;
        crash_epoch_ = state.epoch;
        // All commit storage is prepared. Until completion the namespace/data
        // admission gate remains closed, including while these loops yield.
        for (auto& change : state.pages) {
            auto& file = std::get<regular_file_state>(
              find_inode(change.object)->state);
            if (change.replacement) {
                auto& durable = file.durable_pages.find(change.index)->second;
                durable.bytes = std::move(change.replacement);
                durable.stamp = file.changes;
            } else
                file.durable_pages.erase(change.index);
            if (pause()) co_await crash_pause{*this};
        }
        for (const auto& change : state.files) {
            auto& object = *find_inode(change.object);
            auto& file = std::get<regular_file_state>(object.state);
            const auto before = retained_size(file);
            while (!file.visible_pages.empty()) {
                file.visible_pages.erase(file.visible_pages.begin());
                if (pause()) co_await crash_pause{*this};
            }
            file.visible_size = file.durable_size = change.size;
            file.durable_size_stamp = file.changes;
            file.cleared_from_page.reset();
            static_cast<void>(update_retained_capacity(before, change.size));
            clear_dirty(object);
            if (pause()) co_await crash_pause{*this};
        }
        for (const auto& change : state.names) {
            auto& object = *find_inode(change.parent);
            auto& directory = std::get<directory_state>(object.state);
            if (change.before) --find_inode(*change.before)->durable_links;
            if (change.visible) --find_inode(*change.visible)->visible_links;
            if (change.chosen) {
                auto* target = find_inode(*change.chosen);
                ++target->durable_links;
                ++target->visible_links;
                directory.durable.find(change.name)->second = *change.chosen;
            } else if (change.before)
                directory.durable.erase(change.name);
            directory.unsynced.erase(change.name);
            std::int64_t delta = -static_cast<std::int64_t>(change.name.size());
            if (change.chosen && !change.before)
                delta += static_cast<std::int64_t>(change.name.size());
            if (!change.chosen && change.before)
                delta -= static_cast<std::int64_t>(change.name.size());
            apply_path_delta(delta);
            directory.synced_sequence = next_namespace_sequence_ - 1U;
            if (directory.unsynced.empty()) clear_dirty(object);
            if (pause()) co_await crash_pause{*this};
        }
        while (!namespace_history_.empty()) {
            auto group = namespace_history_.begin();
            release_namespace_group(group->second);
            namespace_history_.erase(group);
            if (pause()) co_await crash_pause{*this};
        }
    } catch (const runtime::detail::file_operation_exception& error) {
        state.failure = error.error();
    } catch (...) {
        state.exception = std::current_exception();
    }
    // Preparation failure rolls back hidden placeholders. Each destructor and
    // erasure is bounded; no whole-store destruction is hidden in clear().
    if (!state.committed) {
        for (const auto& change : state.pages) {
            if (change.inserted)
                std::get<regular_file_state>(find_inode(change.object)->state)
                  .durable_pages.erase(change.index);
            if (pause()) co_await crash_pause{*this};
        }
        for (const auto& change : state.names) {
            if (change.inserted)
                std::get<directory_state>(find_inode(change.parent)->state)
                  .durable.erase(change.name);
            if (pause()) co_await crash_pause{*this};
        }
        for (const auto id : state.marked) {
            clear_dirty(*find_inode(fake_object_id{id}));
            if (pause()) co_await crash_pause{*this};
        }
    }
    while (!state.in_flight.empty()) {
        state.in_flight.pop_back();
        if (pause()) co_await crash_pause{*this};
    }
    while (!state.marked.empty()) {
        state.marked.pop_back();
        if (pause()) co_await crash_pause{*this};
    }
    while (!state.pages.empty()) {
        state.pages.pop_back();
        if (pause()) co_await crash_pause{*this};
    }
    while (!state.files.empty()) {
        state.files.pop_back();
        if (pause()) co_await crash_pause{*this};
    }
    while (!state.names.empty()) {
        state.names.pop_back();
        if (pause()) co_await crash_pause{*this};
    }
    while (!state.overrides.empty()) {
        state.overrides.erase(state.overrides.begin());
        if (pause()) co_await crash_pause{*this};
    }
    while (!state.required_names.empty()) {
        state.required_names.erase(state.required_names.begin());
        if (pause()) co_await crash_pause{*this};
    }
    while (!state.empty_dependencies.empty()) {
        state.empty_dependencies.erase(state.empty_dependencies.begin());
        if (pause()) co_await crash_pause{*this};
    }
    while (!state.required.empty()) {
        state.required.erase(state.required.begin());
        if (pause()) co_await crash_pause{*this};
    }
    if (state.committed || state_ == fake_file_system_state::stopping) {
        generation_ = generation_ == UINT64_MAX ? 1U : generation_ + 1U;
        while (!open_objects_.empty()) {
            const auto id = *open_objects_.begin();
            if (auto* object = find_inode(fake_object_id{id}))
                object->open_references = 0;
            open_objects_.erase(id);
            if (pause()) co_await crash_pause{*this};
        }
        open_handles_ = 0;
    }
    // Reuse startup-bounded ID work storage, not a filesystem snapshot.
    collection_worklist_.reset();
    for (const auto& [id, object] : objects_) {
        static_cast<void>(object);
        collection_worklist_.push_back(id);
        if (pause()) co_await crash_pause{*this};
    }
    const auto active_object = pending_.at(active.value()).object;
    for (std::size_t index = 0; index < collection_worklist_.size(); ++index) {
        const auto id = fake_object_id{collection_worklist_[index]};
        auto* object = find_inode(id);
        if (
          object == nullptr || id.value() == 1 || object->visible_links
          || object->durable_links || object->history_references
          || object->open_references
          || object->pending_references
               > (active_object && *active_object == id ? 1U : 0U)) {
            if (pause()) co_await crash_pause{*this};
            continue;
        }
        if (object->kind == fake_file_kind::regular) {
            auto& file = std::get<regular_file_state>(object->state);
            const auto retained = retained_size(file);
            while (!file.visible_pages.empty()) {
                file.visible_pages.erase(file.visible_pages.begin());
                if (pause()) co_await crash_pause{*this};
            }
            while (!file.durable_pages.empty()) {
                file.durable_pages.erase(file.durable_pages.begin());
                if (pause()) co_await crash_pause{*this};
            }
            file.visible_size = file.durable_size = 0;
            file.cleared_from_page.reset();
            static_cast<void>(update_retained_capacity(retained, 0));
        } else {
            auto& directory = std::get<directory_state>(object->state);
            while (!directory.durable.empty()) {
                const auto child_id = directory.durable.begin()->second;
                const auto& name = directory.durable.begin()->first;
                auto* child = find_inode(child_id);
                --child->durable_links;
                if (!directory.unsynced.contains(name)) --child->visible_links;
                retained_path_bytes_ -= name.size();
                directory.durable.erase(directory.durable.begin());
                collection_worklist_.push_back(child_id.value());
                if (pause()) co_await crash_pause{*this};
            }
            while (!directory.unsynced.empty()) {
                const auto child_id = directory.unsynced.begin()->second;
                retained_path_bytes_
                  -= directory.unsynced.begin()->first.size();
                if (child_id) {
                    --find_inode(*child_id)->visible_links;
                    collection_worklist_.push_back(child_id->value());
                }
                directory.unsynced.erase(directory.unsynced.begin());
                if (pause()) co_await crash_pause{*this};
            }
        }
        clear_dirty(*object);
        if (object->pending_references == 0) objects_.erase(id.value());
        if (pause()) co_await crash_pause{*this};
    }
    if (scheduler_->trace_failed() && !state.failure)
        state.failure = *scheduler_->trace_failure();
    if (state.committed && !scheduler_->trace_failed()) {
        auto observed = scheduler_->observe_effect(
          {.kind = trace_event_kind::filesystem,
           .stable_id = active.value(),
           .coordinate_a = state.epoch,
           .effect = trace_action::crash_completed},
          {},
          state.applied_trace);
        if (!observed && !state.failure) state.failure = observed.error();
    }
    if (state.exception) std::rethrow_exception(state.exception);
    if (state.failure) co_return runtime::failure(*state.failure);
    co_return runtime::result<void>{};
}

void fake_file_system::finish_selective_crash(
  fake_operation_id active,
  seastar::future<runtime::result<void>> outcome) noexcept {
    auto* operation = pending_.find(active.value());
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      operation != nullptr,
      "crash lost its completion owner");
    // A crash that failed before it took effect rolled the device back and
    // kept its handles, so the device stays up; the operations in flight
    // were aborted when it began, as for any crash.
    const bool crashed = crash_ && crash_->committed;
    crash_.reset();
    if (state_ != fake_file_system_state::stopping) {
        state_ = fake_file_system_state::open;
        if (crashed) down_ = true;
    }
    operation_changed_.broadcast();
    runtime::result<void> result;
    try {
        result = outcome.get();
    } catch (...) {
        finish_exception(*operation, std::current_exception());
        return;
    }
    if (!result)
        finish(*operation, runtime::failure(result.error()), true);
    else if (operation->kind == pending_kind::crash_control)
        finish(*operation, pending_value{std::monostate{}}, true);
    else
        finish(*operation, runtime::failure(file_error(errc::aborted)), true);
}

void fake_file_system::restore_durable_state() noexcept {
    assert_current();
    while (dirty_head_ != 0) {
        auto* object = find_inode(fake_object_id{dirty_head_});
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          object != nullptr && object->crash_dirty,
          "dirty fake inode list contains a missing object");
        clear_dirty(*object);
        if (object->kind == fake_file_kind::regular) {
            auto& file = std::get<regular_file_state>(object->state);
            const auto before = retained_size(file);
            file.visible_pages.clear();
            file.visible_size = file.durable_size;
            file.cleared_from_page.reset();
            static_cast<void>(
              update_retained_capacity(before, file.durable_size));
            continue;
        }

        auto& directory = std::get<directory_state>(object->state);
        for (const auto& [name, replacement] : directory.unsynced) {
            const auto durable = directory.durable.find(name);
            const std::optional<fake_object_id> durable_child
              = durable == directory.durable.end()
                  ? std::optional<fake_object_id>{}
                  : std::optional<fake_object_id>{durable->second};
            if (
              replacement
              && (!durable_child || *replacement != *durable_child)) {
                auto* child = find_inode(*replacement);
                --child->visible_links;
            }
            if (
              durable_child
              && (!replacement || *replacement != *durable_child)) {
                ++find_inode(*durable_child)->visible_links;
            }
            retained_path_bytes_ -= name.size();
        }
        for (const auto& [name, replacement] : directory.unsynced) {
            static_cast<void>(name);
            if (replacement) {
                collect_unreachable(*replacement);
            }
        }
        directory.unsynced.clear();
    }
    invalidate_handles();
}

void fake_file_system::invalidate_handles() noexcept {
    assert_current();
    generation_ = generation_ == std::numeric_limits<std::uint64_t>::max()
                    ? 1U
                    : generation_ + 1U;
    for (const auto value : open_objects_) {
        const fake_object_id id{value};
        auto* object = find_inode(id);
        if (object == nullptr) {
            continue;
        }
        object->open_references = 0;
        collect_unreachable(id);
    }
    open_objects_.clear();
    open_handles_ = 0;
}

runtime::result<void>
fake_file_system::schedule_terminal(pending_operation& operation) noexcept {
    assert_current();
    if (operation.phase == pending_phase::terminal_scheduled) {
        return {};
    }
    if (operation.phase == pending_phase::discard_pending) {
        const auto* failure = scheduler_->trace_failure();
        return runtime::failure(
          failure != nullptr ? *failure : file_error(errc::replay_divergence));
    }
    if (
      operation.phase == pending_phase::queued
      || operation.phase == pending_phase::crash_apply_scheduled
      || operation.phase == pending_phase::partial_resize_apply_scheduled) {
        const auto canceled = scheduler_->cancel(operation.completion_event);
        if (!canceled) {
            operation.phase = pending_phase::discard_pending;
            return runtime::failure(canceled.error());
        }
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          *canceled,
          "fake terminal transition lost its queued event");
    } else {
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          operation.phase == pending_phase::parked,
          "fake terminal transition observed an invalid phase");
        const auto index = static_cast<std::size_t>(operation.kind);
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          parked_operations_ != 0 && parked_by_kind_[index] != 0,
          "fake terminal transition lost parked-operation accounting");
        --parked_operations_;
        --parked_by_kind_[index];
        operation_changed_.broadcast();
    }

    operation.phase = pending_phase::terminal_scheduled;
    operation.terminal_event.release();
    const auto id = operation.id;
    auto terminal = scheduler_->schedule(
      scheduler_->now(),
      event_priority::normal(),
      [this, id] noexcept { complete_terminal(id); },
      trace_event_descriptor{
        .kind = operation.trace_kind,
        .stable_id = id.value(),
        .result = static_cast<std::uint32_t>(errc::aborted),
        .effect = trace_action::operation_discarded,
      },
      event_cleanup_policy::invoke,
      std::move(operation.terminal_trace));
    if (!terminal) {
        operation.phase = pending_phase::discard_pending;
        return runtime::failure(terminal.error());
    }
    operation.completion_event = *terminal;
    return {};
}

runtime::result<void> fake_file_system::begin_crash(fake_operation_id active) {
    assert_current();
    if (crash_epoch_ == UINT64_MAX)
        return runtime::failure(file_error(errc::out_of_range));
    auto& active_operation = pending_.at(active.value());
    if (config_.crash_policy) {
        if (auto prepared = prepare_selective_crash(active); !prepared)
            return prepared;
    }

    pending_.copy_keys(pending_ids_);
    std::ranges::sort(pending_ids_);
    for (const auto value : pending_ids_) {
        if (value == active.value()) {
            continue;
        }
        auto* operation = pending_.find_any(value);
        if (operation == nullptr) {
            continue;
        }
        // Each ends in a turn of the shard that asked for it.
        const virtual_shard_turn turn{operation->owner().value()};
        if (auto scheduled = schedule_terminal(*operation); !scheduled) {
            crash_.reset();
            return runtime::failure(scheduled.error());
        }
    }

    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      active_operation.crash_event.active()
        && active_operation.crash_trace.active(),
      "crash operation has no reserved apply event");
    active_operation.phase = pending_phase::crash_apply_scheduled;
    active_operation.crash_event.release();
    auto applied = scheduler_->schedule(
      scheduler_->now(),
      config_.crash_policy ? event_priority::normal()
                           : event_priority::highest(),
      [this, active] noexcept { apply_crash(active); },
      trace_event_descriptor{
        .kind = trace_event_kind::filesystem,
        .domain = runtime::descriptor_for(active_operation.point)->id.value(),
        .stable_id = active.value(),
        .result = static_cast<std::uint32_t>(
          config_.crash_policy
              || active_operation.kind == pending_kind::crash_control
            ? errc::success
            : errc::aborted),
        .effect = config_.crash_policy ? trace_action::crash_started
                                       : trace_action::crash_applied,
      },
      event_cleanup_policy::invoke,
      std::move(active_operation.crash_trace));
    if (!applied) {
        active_operation.phase = pending_phase::queued;
        crash_.reset();
        return runtime::failure(applied.error());
    }
    active_operation.completion_event = *applied;
    state_ = fake_file_system_state::crashing;
    operation_changed_.broadcast();
    return {};
}

runtime::result<void>
fake_file_system::begin_partial_resize(fake_operation_id active) {
    assert_current();
    auto& operation = pending_.at(active.value());
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      operation.kind == pending_kind::truncate
        && operation.fault.action() == runtime::fault_action::partial_resize
        && operation.truncate_commit.has_value()
        && operation.partial_resize_event.active()
        && operation.partial_resize_trace.active(),
      "partial resize lost its prepared commit or reservation");
    const auto* io = std::get_if<native_io_operation>(&operation.payload);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      io != nullptr,
      "partial resize lost its requested size");

    operation.phase = pending_phase::partial_resize_apply_scheduled;
    operation.partial_resize_event.release();
    auto applied = scheduler_->schedule(
      scheduler_->now(),
      event_priority::highest(),
      [this, active] noexcept { apply_partial_resize(active); },
      trace_event_descriptor{
        .kind = trace_event_kind::file,
        .domain = runtime::descriptor_for(
                    runtime::builtin_fault_point::file_truncate)
                    ->id.value(),
        .stable_id = active.value(),
        .coordinate_a = operation.fault_a,
        .coordinate_b = operation.fault_b,
        .value = io->position,
        .result = static_cast<std::uint8_t>(
                    runtime::fault_action::partial_resize)
                  | UINT32_C(0x100),
        .effect = trace_action::partial_resize_applied,
      },
      event_cleanup_policy::invoke,
      std::move(operation.partial_resize_trace));
    if (!applied) {
        operation.phase = pending_phase::queued;
        operation.truncate_commit.reset();
        return runtime::failure(applied.error());
    }
    operation.completion_event = *applied;
    ++partial_resizes_;
    return {};
}

void fake_file_system::complete_terminal(fake_operation_id id) noexcept {
    assert_current();
    auto* operation = pending_.find(id.value());
    if (operation == nullptr) {
        return;
    }
    if (scheduler_->discarding_failed_event()) [[unlikely]] {
        const auto* failure = scheduler_->trace_failure();
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          failure != nullptr,
          "discarded fake terminal event has no trace failure");
        discard_operation(*operation, *failure);
        return;
    }
    finish(*operation, runtime::failure(file_error(errc::aborted)), true);
}

void fake_file_system::apply_crash(fake_operation_id active) noexcept {
    assert_current();
    auto* operation = pending_.find(active.value());
    if (operation == nullptr) {
        return;
    }
    if (crash_) {
        if (scheduler_->discarding_failed_event())
            crash_->failure = *scheduler_->trace_failure();
        crash_task_.emplace(run_selective_crash(active).then_wrapped(
          [this,
           active](seastar::future<runtime::result<void>> outcome) noexcept {
              finish_selective_crash(active, std::move(outcome));
          }));
        return;
    }
    if (scheduler_->discarding_failed_event()) [[unlikely]] {
        const auto* failure = scheduler_->trace_failure();
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          failure != nullptr,
          "discarded fake crash event has no trace failure");
        discard_operation(*operation, *failure);
        return;
    }
    ++crash_epoch_;
    restore_durable_state();
    state_ = fake_file_system_state::open;
    down_ = true;
    operation_changed_.broadcast();
    if (operation->kind == pending_kind::crash_control) {
        finish(*operation, pending_value{std::monostate{}}, true);
    } else {
        finish(*operation, runtime::failure(file_error(errc::aborted)), true);
    }
}

void fake_file_system::apply_partial_resize(fake_operation_id active) noexcept {
    assert_current();
    auto* operation = pending_.find(active.value());
    if (operation == nullptr) {
        return;
    }
    if (scheduler_->discarding_failed_event()) [[unlikely]] {
        const auto* failure = scheduler_->trace_failure();
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          failure != nullptr,
          "discarded partial resize has no trace failure");
        discard_operation(*operation, *failure);
        return;
    }
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      operation->phase == pending_phase::partial_resize_apply_scheduled
        && operation->truncate_commit.has_value(),
      "partial resize apply lost its prepared transaction");
    auto prepared = std::move(*operation->truncate_commit);
    operation->truncate_commit.reset();
    --partial_resizes_;
    commit_truncate(std::move(prepared));
    finish(*operation, runtime::failure(file_error(errc::io_failure)), true);
}

void fake_file_system::discard_operation(
  pending_operation& operation,
  const runtime::operation_error& failure) noexcept {
    assert_current();
    if (state_ == fake_file_system_state::stopping && !stop_failure_) {
        stop_failure_.emplace(failure);
    }
    finish(operation, runtime::failure(failure), true);
}

void fake_file_system::discard_remaining(
  const runtime::operation_error& failure) noexcept {
    assert_current();
    pending_.copy_keys(pending_ids_);
    std::ranges::sort(pending_ids_);
    for (const auto value : pending_ids_) {
        if (crash_ && value == crash_->active.value()) continue;
        if (auto* operation = pending_.find_any(value); operation != nullptr) {
            const virtual_shard_turn turn{operation->owner().value()};
            discard_operation(*operation, failure);
        }
    }
}

void fake_file_system::finish_stop() noexcept {
    assert_current();
    KWAQUE_INVARIANT(
      fake_storage_drained_invariant,
      state_ == fake_file_system_state::stopping && pending_operations_ == 0,
      "fake filesystem stop completed with pending operations");
    state_ = fake_file_system_state::stopped;
    if (stop_failure_) {
        stop_done_->set_value(runtime::failure(*stop_failure_));
    } else {
        stop_done_->set_value(runtime::result<void>{});
    }
}

runtime::result<void>
fake_file_system::retain_open_reference(fake_object_id id) noexcept {
    assert_current();
    auto* selected = find_inode(id);
    if (selected == nullptr) {
        return runtime::failure(file_error(errc::not_found));
    }
    if (
      selected->open_references == std::numeric_limits<std::uint32_t>::max()) {
        return runtime::failure(file_error(errc::resource_exhausted));
    }
    if (selected->open_references == 0) {
        const auto [position, inserted] = open_objects_.insert(id.value());
        static_cast<void>(position);
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          inserted,
          "open fake inode was already tracked");
    }
    ++selected->open_references;
    return {};
}

runtime::result<seastar::file> fake_file_system::make_native_file_for_test(
  fake_object_id id, runtime::file_access access) {
    assert_current();
    const auto* object = find_inode(id);
    if (object == nullptr) {
        return runtime::failure(file_error(errc::not_found));
    }
    if (object->kind != fake_file_kind::regular) {
        return runtime::failure(file_error(errc::is_a_directory));
    }
    if (open_handles_ == config_.maximum_open_handles) {
        return runtime::failure(
          runtime::make_file_error(
            errc::queue_full,
            runtime::file_failure_detail::admission_not_dispatched));
    }
    auto handle = seastar::make_lw_shared<open_handle_state>();
    seastar::file native{seastar::make_shared<native_file_impl>(
      *this, id, access, generation_, handle)};
    if (auto retained = retain_open_reference(id); !retained) {
        return runtime::failure(retained.error());
    }
    ++open_handles_;
    handle->reference_owned = true;
    return native;
}

void fake_file_system::release_open_reference(fake_object_id id) {
    assert_current();
    auto* selected = find_inode(id);
    if (selected == nullptr || selected->open_references == 0) {
        return;
    }
    --selected->open_references;
    if (selected->open_references == 0) {
        const auto erased = open_objects_.erase(id.value());
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          erased != 0,
          "closed fake inode was not tracked");
    }
    collect_unreachable(id);
}

void fake_file_system::release_handle_reference(
  fake_object_id id, const seastar::lw_shared_ptr<open_handle_state>& handle) {
    assert_current();
    if (handle) {
        handle->assert_current();
    }
    if (!handle || !handle->reference_owned) {
        return;
    }
    handle->reference_owned = false;
    handle->lifecycle = handle_lifecycle::closed;
    // A crash already released every reference in the older generation.
    // Its late handle cleanup must not debit a newly reopened handle.
    if (handle->generation != generation_) {
        return;
    }
    release_open_reference(id);
    if (open_handles_ != 0) {
        --open_handles_;
    }
}

runtime::result<fake_operation_id>
fake_file_system::issue_operation_id() noexcept {
    assert_current();
    if (operation_ids_exhausted_) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    const fake_operation_id id{next_operation_id_};
    if (next_operation_id_ == std::numeric_limits<std::uint64_t>::max()) {
        operation_ids_exhausted_ = true;
    } else {
        ++next_operation_id_;
    }
    return id;
}

seastar::future<>
fake_file_system::wait_submitted(pending_kind kind, std::uint64_t count) {
    assert_current();
    const auto index = static_cast<std::size_t>(kind);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      kind != pending_kind::count && count != 0,
      "fake submission wait requires a valid kind and count");
    return operation_changed_.wait([this, index, count] {
        const auto submitted
          = index == static_cast<std::size_t>(pending_kind::read)
              ? submitted_by_kind_[index]
                  + submitted_by_kind_[static_cast<std::size_t>(
                    pending_kind::bulk_read)]
              : submitted_by_kind_[index];
        return submitted >= count || state_ != fake_file_system_state::open;
    });
}

seastar::future<>
fake_file_system::wait_parked(pending_kind kind, std::uint32_t count) {
    assert_current();
    const auto index = static_cast<std::size_t>(kind);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      kind != pending_kind::count && count != 0,
      "fake parked-operation wait requires a valid kind and count");
    return operation_changed_.wait([this, index, count] {
        const auto parked = index
                                == static_cast<std::size_t>(pending_kind::read)
                              ? parked_by_kind_[index]
                                  + parked_by_kind_[static_cast<std::size_t>(
                                    pending_kind::bulk_read)]
                              : parked_by_kind_[index];
        return parked >= count || state_ != fake_file_system_state::open;
    });
}

runtime::result<void> fake_file_system::validate_submission(
  pending_kind kind,
  byte_count retained_bytes,
  std::uint64_t retained_path_bytes,
  bool open_slot) const noexcept {
    // A device that is down takes another crash, which finds nothing more
    // to lose, and nothing else.
    if (
      state_ == fake_file_system_state::crashing
      || (down_ && kind != pending_kind::crash_control)) {
        return runtime::failure(file_error(errc::unavailable));
    }
    if (state_ != fake_file_system_state::open) {
        return runtime::failure(file_error(errc::closed));
    }
    if (scheduler_ == nullptr || faults_ == nullptr) {
        return runtime::failure(file_error(errc::unavailable));
    }
    if (retained_bytes > config_.maximum_operation_bytes) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    if (
      pending_operations_ == config_.maximum_pending_operations
      || retained_bytes.value()
           > config_.maximum_pending_bytes.value() - pending_bytes_.value()
      || retained_path_bytes > config_.maximum_retained_path_bytes.value()
                                 - retained_path_bytes_ - history_name_bytes_
                                 - pending_path_bytes_
      || (open_slot && open_handles_ + pending_opens_ == config_.maximum_open_handles)
      || (is_read_operation(kind) && pending_reads_ == config_.maximum_pending_reads)
      || (is_write_operation(kind) && pending_writes_ == config_.maximum_pending_writes)) {
        return runtime::failure(
          runtime::make_file_error(
            errc::queue_full,
            runtime::file_failure_detail::admission_not_dispatched));
    }
    if (operation_ids_exhausted_) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    if (
      submitted_by_kind_[static_cast<std::size_t>(kind)]
      == std::numeric_limits<std::uint64_t>::max()) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    return {};
}

std::uint64_t fake_file_system::next_occurrence(
  runtime::builtin_fault_point point,
  std::optional<fake_object_id> object) const noexcept {
    const auto index = static_cast<std::size_t>(point);
    const auto current = object ? find_inode(*object)->occurrences[index]
                                : global_occurrences_[index];
    return current == std::numeric_limits<std::uint64_t>::max() ? 0
                                                                : current + 1U;
}

void fake_file_system::commit_occurrence(
  runtime::builtin_fault_point point,
  std::optional<fake_object_id> object) noexcept {
    const auto index = static_cast<std::size_t>(point);
    auto& occurrence = object ? find_inode(*object)->occurrences[index]
                              : global_occurrences_[index];
    ++occurrence;
}

bool fake_file_system::is_read_operation(pending_kind kind) noexcept {
    return kind == pending_kind::read || kind == pending_kind::bulk_read;
}

bool fake_file_system::is_write_operation(pending_kind kind) noexcept {
    return kind == pending_kind::write;
}

bool fake_file_system::changes_device(pending_kind kind) noexcept {
    switch (kind) {
    case pending_kind::open:
    case pending_kind::create_directories:
    case pending_kind::remove_file:
    case pending_kind::remove_directory:
    case pending_kind::rename:
    case pending_kind::sync_directory:
    case pending_kind::write:
    case pending_kind::flush:
    case pending_kind::truncate:
    case pending_kind::close:
    case pending_kind::cursor_sync:
        return true;
    case pending_kind::exists:
    case pending_kind::stat:
    case pending_kind::list:
    case pending_kind::read:
    case pending_kind::bulk_read:
    case pending_kind::size:
    case pending_kind::crash_control:
    case pending_kind::space:
    case pending_kind::cursor_open:
    case pending_kind::cursor_next:
    case pending_kind::cursor_close:
    case pending_kind::count:
        break;
    }
    return false;
}

runtime::monotonic_duration fake_file_system::operation_latency(
  fake_operation_id operation, pending_kind kind) const noexcept {
    const auto minimum = is_read_operation(kind) ? config_.read_latency_min
                         : is_write_operation(kind)
                           ? config_.write_latency_min
                           : runtime::monotonic_duration{};
    const auto mean = is_read_operation(kind) ? config_.read_latency_mean
                      : is_write_operation(kind)
                        ? config_.write_latency_mean
                        : runtime::monotonic_duration{};
    if (mean.nanoseconds() == 0 || mean == minimum) {
        return minimum;
    }
    const auto doubled = mean.nanoseconds()
                             > (std::numeric_limits<std::uint64_t>::max() - 1U)
                                 / 2U
                           ? std::numeric_limits<std::uint64_t>::max()
                           : mean.nanoseconds() * 2U + 1U;
    const auto coordinate = random_coordinate::make(
      random_domain::storage_decision,
      operation.value(),
      static_cast<std::uint8_t>(kind) + 1U);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      coordinate.has_value(),
      "fake file latency produced an invalid coordinate");
    deterministic_random random{faults_->master_seed()};
    auto cursor = random.cursor(*coordinate, 0);
    const auto sampled = runtime::uniform_u64(cursor, doubled);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      sampled.has_value(),
      "fake file latency produced an invalid bound");
    return runtime::monotonic_duration{
      std::max(minimum.nanoseconds(), *sampled)};
}

runtime::result<runtime::monotonic_time> fake_file_system::completion_deadline(
  runtime::fault_decision fault,
  fake_operation_id operation,
  pending_kind kind) const noexcept {
    auto delay = config_.base_latency;
    if (
      const auto latency = delay.checked_add(
        operation_latency(operation, kind))) {
        delay = *latency;
    } else {
        return runtime::failure(file_error(errc::out_of_range));
    }
    if (const auto injected = fault.delay()) {
        const auto combined = delay.checked_add(*injected);
        if (!combined) {
            return runtime::failure(file_error(errc::out_of_range));
        }
        delay = *combined;
    }
    const auto deadline = scheduler_->now().checked_add(delay);
    if (!deadline || *deadline > scheduler_->limits().maximum_deadline()) {
        return runtime::failure(file_error(errc::out_of_range));
    }
    return *deadline;
}

seastar::future<runtime::result<fake_file_system::pending_value>>
fake_file_system::submit_file_operation(
  pending_kind kind,
  runtime::builtin_fault_point point,
  fake_object_id object,
  std::uint64_t position,
  std::uint64_t bytes,
  const char* source,
  char* destination,
  seastar::io_intent* intent,
  std::uint64_t generation,
  seastar::lw_shared_ptr<open_handle_state> handle) {
    assert_current();
    if (handle) {
        handle->assert_current();
    }
    const byte_count retained{bytes};
    if (
      generation != generation_
      || bytes > config_.maximum_operation_bytes.value()
      || bytes > std::numeric_limits<std::uint64_t>::max() - position) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(file_error(
            generation != generation_ ? errc::aborted : errc::out_of_range)));
    }
    if (auto valid = validate_submission(kind, retained, 0, false); !valid) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(valid.error()));
    }
    prepared_operation operation{
      fake_operation_id{next_operation_id_}, kind, point};
    operation.object = object;
    auto& io = operation.payload.emplace<native_io_operation>();
    io.position = position;
    io.requested_bytes = bytes;
    io.source = source;
    io.destination = destination;
    io.generation = generation;
    io.intent.emplace(intent);
    io.handle = std::move(handle);
    if (kind == pending_kind::flush) {
        // The flush covers what was applied to the file when it was asked
        // for; its completion makes only that durable.
        if (
          const auto* target = find_inode(object);
          target != nullptr && target->kind == fake_file_kind::regular) {
            const auto& file = std::get<regular_file_state>(target->state);
            io.cover.emplace(
              flush_cover{
                .size = file.visible_size,
                .cleared_from_page = file.cleared_from_page,
                .changes = file.changes});
            if (partial_resizes_ != 0) {
                io.cover->pages = file.visible_pages;
                io.cover->copied = true;
            }
        }
    }
    if (kind == pending_kind::bulk_read && bytes != 0) {
        io.snapshot = seastar::temporary_buffer<char>(
          static_cast<std::size_t>(bytes));
        io.destination = io.snapshot.get_write();
    } else if (bytes != 0 && (source != nullptr || destination != nullptr)) {
        const char* observed = source != nullptr ? source : destination;
        io.snapshot = seastar::temporary_buffer<char>(
          observed, static_cast<std::size_t>(bytes));
    }
    return submit(
      std::move(operation),
      runtime::fault_object_key::from_u64(object.value()),
      retained,
      trace_event_descriptor{
        .kind = trace_event_kind::file,
        .stable_id = next_operation_id_,
      });
}

seastar::future<runtime::result<fake_file_system::pending_value>>
fake_file_system::submit(
  prepared_operation owned_operation,
  runtime::fault_object_key object_key,
  byte_count retained_bytes,
  trace_event_descriptor descriptor) {
    assert_current();
    auto* operation = &owned_operation;
    const auto* metadata = std::get_if<metadata_operation>(&operation->payload);
    const auto* io = std::get_if<native_io_operation>(&operation->payload);
    const auto path_bytes
      = metadata == nullptr
          ? 0U
          : (metadata->path ? retained_path_size(*metadata->path) : 0U)
              + (metadata->destination_path ? retained_path_size(*metadata->destination_path) : 0U);
    const auto requested_bytes = io == nullptr ? 0U : io->requested_bytes;
    const auto io_position = io == nullptr ? 0U : io->position;
    if (
      auto valid = validate_submission(
        operation->kind, retained_bytes, path_bytes, operation->open_slot);
      !valid) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(valid.error()));
    }
    const auto occurrence = next_occurrence(
      operation->point, operation->object);
    if (occurrence == 0) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(file_error(errc::out_of_range)));
    }
    auto occurrence_value = runtime::fault_occurrence::make(occurrence);
    if (!occurrence_value) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(occurrence_value.error()));
    }
    const runtime::fault_request request{
      .point = runtime::descriptor_for(operation->point)->id,
      .occurrence = *occurrence_value,
      .object = object_key};
    auto prepared
      = faults_->has_contextual_rules(operation->point)
          ? faults_->prepare_contextual(
              request,
              storage_fault_key(
                {.scope = (config_.device_scope << 8U) | request.point.value(),
                 .object = operation->object ? operation->object->value() : 0U,
                 .generation = generation_,
                 .position = io_position,
                 .epoch = crash_epoch_}))
          : faults_->prepare(request);
    if (!prepared) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(prepared.error()));
    }
    operation->fault = prepared->preview();
    operation->configured_action = operation->fault.action();

    bool applicable = operation->fault.action() != runtime::fault_action::none;
    if (operation->fault.action() == runtime::fault_action::short_operation) {
        const auto cap = operation->fault.short_operation_bytes()->value();
        if (cap >= requested_bytes) {
            operation->fault = runtime::fault_decision{};
            applicable = false;
        }
    } else if (operation->fault.action() == runtime::fault_action::corrupt) {
        if (requested_bytes == 0) {
            operation->fault = runtime::fault_decision{};
            applicable = false;
        } else {
            operation->fault_a = *prepared->draw_bounded(requested_bytes);
            operation->fault_b = *prepared->draw_bounded(8);
        }
    } else if (operation->fault.action() == runtime::fault_action::torn_write) {
        if (requested_bytes <= 1) {
            operation->fault = runtime::fault_decision{};
            applicable = false;
        } else {
            operation->fault_a = *prepared->draw_bounded(requested_bytes - 1U)
                                 + 1U;
        }
    } else if (operation->fault.action() == runtime::fault_action::misdirect) {
        const auto* inode = operation->object ? find_inode(*operation->object)
                                              : nullptr;
        const auto* file = inode != nullptr
                               && inode->kind == fake_file_kind::regular
                             ? &std::get<regular_file_state>(inode->state)
                             : nullptr;
        const auto length = requested_bytes;
        const auto before = file != nullptr && io_position >= length
                              ? io_position - length + 1U
                              : 0U;
        const auto after_begin = io_position + length;
        const auto after = file != nullptr && file->visible_size >= length
                               && after_begin <= file->visible_size - length
                             ? file->visible_size - length - after_begin + 1U
                             : 0U;
        if (before + after == 0) {
            operation->fault = runtime::fault_decision{};
            applicable = false;
        } else {
            const auto selected = *prepared->draw_bounded(before + after);
            operation->fault_a = selected < before
                                   ? selected
                                   : after_begin + selected - before;
        }
    } else if (
      operation->fault.action() == runtime::fault_action::partial_resize) {
        const auto* inode = operation->object ? find_inode(*operation->object)
                                              : nullptr;
        const auto* file = inode != nullptr
                               && inode->kind == fake_file_kind::regular
                             ? &std::get<regular_file_state>(inode->state)
                             : nullptr;
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          operation->kind == pending_kind::truncate && file != nullptr,
          "partial resize was selected outside regular-file truncate");
        operation->fault_b = file->visible_size;
        const auto lower = std::min(file->visible_size, io_position);
        const auto upper = std::max(file->visible_size, io_position);
        if (upper - lower <= 1U) {
            applicable = false;
        } else {
            operation->fault_a = lower
                                 + *prepared->draw_bounded(upper - lower - 1U)
                                 + 1U;
        }
    }

    const auto deadline = completion_deadline(
      operation->fault, operation->id, operation->kind);
    if (!deadline) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(deadline.error()));
    }
    descriptor.domain = runtime::descriptor_for(operation->point)->id.value();
    descriptor.stable_id = operation->id.value();
    descriptor.coordinate_a = operation->fault_a;
    descriptor.coordinate_b = operation->fault_b;
    descriptor.value = prepared->draws_consumed();
    descriptor.result = static_cast<std::uint8_t>(operation->configured_action)
                        | ((applicable ? 1U : 2U) << 8U);
    if (
      auto available = scheduler_->can_schedule(
        *deadline, descriptor, event_cleanup_policy::invoke);
      !available) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(available.error()));
    }
    auto main_trace = scheduler_->reserve_trace(descriptor);
    auto terminal_event = scheduler_->reserve_event_slot();
    auto terminal_trace = scheduler_->reserve_trace(
      trace_event_descriptor{
        .kind = descriptor.kind,
        .stable_id = operation->id.value(),
        .effect = trace_action::operation_discarded,
      });
    if (!main_trace || !terminal_event || !terminal_trace) {
        const auto error = !main_trace       ? main_trace.error()
                           : !terminal_event ? terminal_event.error()
                                             : terminal_trace.error();
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(error));
    }
    operation->terminal_event = std::move(*terminal_event);
    operation->terminal_trace = std::move(*terminal_trace);
    if (
      operation->fault.file_failure()
      || operation->fault.action() == runtime::fault_action::drop_completion) {
        operation->effect_generation = generation_;
        operation->effect_epoch = crash_epoch_;
        const std::array context{
          trace_context_field{trace_context_key::expected, generation_},
          trace_context_field{trace_context_key::actual, crash_epoch_},
          trace_context_field{trace_context_key::detail, config_.device_scope}};
        const auto observed = trace_event_descriptor{
          .kind = descriptor.kind,
          .domain = descriptor.domain,
          .stable_id = operation->id.value(),
          .effect = trace_action::file_effect_applied};
        auto effect = scheduler_->reserve_effect(observed, context);
        auto returned_descriptor = observed;
        returned_descriptor.effect = trace_action::file_operation_result;
        returned_descriptor.result = UINT32_C(0x10000);
        auto returned = scheduler_->reserve_effect(
          returned_descriptor, context);
        if (!effect || !returned)
            return seastar::make_ready_future<runtime::result<pending_value>>(
              runtime::failure(!effect ? effect.error() : returned.error()));
        operation->effect_trace = std::move(*effect);
        operation->result_trace = std::move(*returned);
        operation->effect_position = io_position;
    }
    if (operation->kind == pending_kind::space) {
        auto reserved = scheduler_->reserve_effect(
          trace_event_descriptor{
            .kind = trace_event_kind::filesystem,
            .domain = runtime::descriptor_for(
                        runtime::builtin_fault_point::filesystem_space)
                        ->id.value(),
            .stable_id = operation->id.value(),
            .effect = trace_action::filesystem_space_sampled});
        if (!reserved) {
            return seastar::make_ready_future<runtime::result<pending_value>>(
              runtime::failure(reserved.error()));
        }
        std::get<metadata_operation>(operation->payload).space_trace
          = std::move(*reserved);
    }
    if (
      operation->fault.action() == runtime::fault_action::partial_resize
      && applicable) {
        auto partial_resize_event = scheduler_->reserve_event_slot();
        auto partial_resize_trace = scheduler_->reserve_trace(
          trace_event_descriptor{
            .kind = trace_event_kind::file,
            .domain = runtime::descriptor_for(
                        runtime::builtin_fault_point::file_truncate)
                        ->id.value(),
            .stable_id = operation->id.value(),
            .coordinate_a = operation->fault_a,
            .coordinate_b = operation->fault_b,
            .value = io_position,
            .result = static_cast<std::uint8_t>(
                        runtime::fault_action::partial_resize)
                      | UINT32_C(0x100),
            .effect = trace_action::partial_resize_applied,
          });
        if (!partial_resize_event || !partial_resize_trace) {
            const auto error = !partial_resize_event
                                 ? partial_resize_event.error()
                                 : partial_resize_trace.error();
            return seastar::make_ready_future<runtime::result<pending_value>>(
              runtime::failure(error));
        }
        operation->partial_resize_event = std::move(*partial_resize_event);
        operation->partial_resize_trace = std::move(*partial_resize_trace);
    }
    if (
      operation->fault.action() == runtime::fault_action::crash
      || operation->kind == pending_kind::crash_control) {
        auto crash_event = scheduler_->reserve_event_slot();
        auto crash_trace = scheduler_->reserve_trace(
          trace_event_descriptor{
            .kind = trace_event_kind::filesystem,
            .domain = runtime::descriptor_for(operation->point)->id.value(),
            .stable_id = operation->id.value(),
            .result = static_cast<std::uint32_t>(
              config_.crash_policy
                  || operation->kind == pending_kind::crash_control
                ? errc::success
                : errc::aborted),
            .effect = config_.crash_policy ? trace_action::crash_started
                                           : trace_action::crash_applied,
          });
        if (!crash_event || !crash_trace) {
            const auto error = !crash_event ? crash_event.error()
                                            : crash_trace.error();
            return seastar::make_ready_future<runtime::result<pending_value>>(
              runtime::failure(error));
        }
        operation->crash_event = std::move(*crash_event);
        operation->crash_trace = std::move(*crash_trace);
    }
    if (
      auto available = scheduler_->can_schedule(
        *deadline, descriptor, event_cleanup_policy::invoke);
      !available) {
        return seastar::make_ready_future<runtime::result<pending_value>>(
          runtime::failure(available.error()));
    }
    operation->accounted_bytes = retained_bytes;
    operation->accounted_path_bytes = path_bytes;
    operation->trace_kind = descriptor.kind;
    const auto id = operation->id;
    const auto submitted_kind = operation->kind;
    const auto [position, inserted] = pending_.try_emplace(
      id.value(), std::move(owned_operation));
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      inserted,
      "pending fake operation ID was already present");
    // Insertion can allocate. Attach the future only after its promise has
    // stable ownership, so rollback cannot abandon a broken promise.
    auto waiting = position->completion.get_future();

    const auto fault_committed = prepared->commit();
    if (!fault_committed) {
        auto failed = std::move(pending_.at(id.value()).completion);
        const auto erased = pending_.erase(id.value());
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          erased,
          "failed fake operation disappeared during rollback");
        failed.set_value(runtime::failure(fault_committed.error()));
        return waiting;
    }
    commit_occurrence(
      pending_.at(id.value()).point, pending_.at(id.value()).object);
    if (pending_.at(id.value()).object) {
        ++find_inode(*pending_.at(id.value()).object)->pending_references;
    }
    if (
      const auto* flushing = std::get_if<native_io_operation>(
        &pending_.at(id.value()).payload);
      flushing != nullptr && flushing->cover && !flushing->cover->copied)
        ++std::get<regular_file_state>(
            find_inode(*pending_.at(id.value()).object)->state)
            .uncopied_covers;
    // A directory sync's cover holds no copy until a name in its directory
    // changes; the directory counts it until then.
    if (
      const auto* held = std::get_if<metadata_operation>(
        &pending_.at(id.value()).payload);
      held != nullptr && held->sync_cover) {
        KWAQUE_INVARIANT(
          fake_directory_transaction_invariant,
          !held->sync_cover->copied,
          "a directory sync's cover was copied before it was submitted");
        ++std::get<directory_state>(
            find_inode(held->sync_cover->directory)->state)
            .uncopied_covers;
    }
    static_cast<void>(issue_operation_id());
    ++pending_operations_;
    pending_reads_ += is_read_operation(pending_.at(id.value()).kind);
    pending_writes_ += is_write_operation(pending_.at(id.value()).kind);
    pending_bytes_ = *pending_bytes_.checked_add(retained_bytes);
    pending_path_bytes_ += path_bytes;
    if (pending_.at(id.value()).open_slot) {
        ++pending_opens_;
    }
    const auto scheduled = scheduler_->schedule(
      *deadline,
      event_priority::normal(),
      [this, id] noexcept { complete(id); },
      descriptor,
      event_cleanup_policy::invoke,
      std::move(*main_trace));
    if (!scheduled) {
        auto& rejected = pending_.at(id.value());
        finish(rejected, runtime::failure(scheduled.error()), true);
    } else {
        pending_.at(id.value()).completion_event = *scheduled;
    }
    ++submitted_by_kind_[static_cast<std::size_t>(submitted_kind)];
    operation_changed_.broadcast();
    return waiting;
}

void fake_file_system::complete(fake_operation_id id) noexcept {
    assert_current();
    auto* found = pending_.find(id.value());
    if (found == nullptr) {
        return;
    }
    auto& operation = *found;
    if (scheduler_->discarding_failed_event()) [[unlikely]] {
        const auto* failure = scheduler_->trace_failure();
        discard_operation(
          operation,
          failure != nullptr ? *failure : file_error(errc::replay_divergence));
        return;
    }
    const bool observe = operation.fault.file_failure()
                         || operation.fault.action()
                              == runtime::fault_action::drop_completion;
    auto reset_effect = seastar::defer(
      [this] noexcept { effect_operation_ = nullptr; });
    effect_operation_ = observe ? &operation : nullptr;
    try {
        auto result = operation.fault.file_failure()
                        ? apply_file_failure(operation)
                        : apply(operation);
        if (changes_device(operation.kind)) ++device_changes_;
        if (
          operation.phase == pending_phase::crash_apply_scheduled
          || operation.phase == pending_phase::partial_resize_apply_scheduled) {
            return;
        }
        const bool resolve = operation.fault.action()
                             != runtime::fault_action::drop_completion;
        if (observe) {
            if (!operation.effect_observed) {
                std::uint64_t bytes = 0;
                if (result) {
                    if (const auto* count = std::get_if<byte_count>(&*result))
                        bytes = count->value();
                    else if (
                      const auto* buffer
                      = std::get_if<seastar::temporary_buffer<std::uint8_t>>(
                        &*result))
                        bytes = buffer->size();
                }
                observe_file_effect(bytes, result.has_value());
            }
            auto recorded = observe_file_result(
              operation, result ? nullptr : &result.error(), resolve ? 1U : 2U);
            if (!recorded) result = runtime::failure(recorded.error());
        }
        effect_operation_ = nullptr;
        finish(operation, std::move(result), resolve);
    } catch (const runtime::detail::file_operation_exception& error) {
        auto delivered = error.error();
        if (observe && !scheduler_->trace_failed()) {
            try {
                if (!operation.effect_observed) observe_file_effect(0, false);
                if (
                  auto recorded = observe_file_result(operation, &delivered, 1);
                  !recorded)
                    delivered = recorded.error();
            } catch (...) {
                if (scheduler_->trace_failed())
                    delivered = *scheduler_->trace_failure();
            }
        }
        effect_operation_ = nullptr;
        finish(operation, runtime::failure(delivered), true);
    } catch (...) {
        const auto exception = std::current_exception();
        if (observe && !scheduler_->trace_failed()) {
            try {
                if (!operation.effect_observed) observe_file_effect(0, false);
                static_cast<void>(observe_file_result(operation, nullptr, 3));
            } catch (...) { /* The original exception remains primary. */
            }
        }
        effect_operation_ = nullptr;
        finish_exception(operation, exception);
    }
}

void fake_file_system::finish_exception(
  pending_operation& operation, std::exception_ptr exception) noexcept {
    const auto id = operation.id;
    auto completion = std::move(operation.completion);
    const auto accounted_bytes = operation.accounted_bytes;
    const auto accounted_path_bytes = operation.accounted_path_bytes;
    const auto kind = operation.kind;
    const bool open_slot = operation.open_slot;
    const auto object = operation.object;
    release_flush_cover(operation);
    auto cover = take_sync_cover(operation);
    const auto erased = pending_.erase(id.value());
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      erased,
      "failed fake operation disappeared during cleanup");
    --pending_operations_;
    pending_reads_ -= is_read_operation(kind);
    pending_writes_ -= is_write_operation(kind);
    pending_bytes_ = *pending_bytes_.checked_sub(accounted_bytes);
    pending_path_bytes_ -= accounted_path_bytes;
    if (open_slot) {
        --pending_opens_;
    }
    if (object) {
        --find_inode(*object)->pending_references;
        collect_unreachable(*object);
    }
    release_sync_cover(cover);
    completion.set_exception(exception);
    if (
      state_ == fake_file_system_state::stopping && pending_operations_ == 0) {
        finish_stop();
    }
}

runtime::result<fake_file_system::pending_open>
fake_file_system::apply_open(metadata_operation& metadata, bool& open_slot) {
    assert_current();
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      metadata.path.has_value(),
      "fake open completion has no canonical path");
    if (auto valid = metadata.open_options.validate(); !valid) {
        return runtime::failure(valid.error());
    }

    auto existing = lookup(*metadata.path);
    const bool creating = !existing;
    if (
      creating
      && (existing.error().code() != errc::not_found || !metadata.open_options.create)) {
        return runtime::failure(existing.error());
    }

    const fake_object_id id = existing ? *existing
                                       : fake_object_id{next_object_id_};
    auto* selected = existing ? find_inode(id) : nullptr;
    if (selected != nullptr) {
        if (selected->kind != fake_file_kind::regular) {
            return runtime::failure(file_error(errc::is_a_directory));
        }
        if (metadata.open_options.create && metadata.open_options.exclusive) {
            return runtime::failure(file_error(errc::already_exists));
        }
        if (
          selected->open_references
          == std::numeric_limits<std::uint32_t>::max()) {
            return runtime::failure(file_error(errc::resource_exhausted));
        }
    }
    if (open_handles_ == config_.maximum_open_handles) {
        return runtime::failure(file_error(errc::queue_full));
    }

    // Allocate every ownership block before create/truncate can mutate
    // namespace or file state. The runtime handle is assembled only after
    // commit, since it requires an explicit close once constructed.
    runtime::operation_statistics_owner statistics;
    auto handle = seastar::make_lw_shared<open_handle_state>();
    handle->synchronous = metadata.open_options.synchronous;
    seastar::file native{seastar::make_shared<native_file_impl>(
      *this, id, metadata.open_options.access, generation_, handle)};

    bool inserted_open_tracking = false;
    if (selected == nullptr || selected->open_references == 0) {
        const auto [position, inserted] = open_objects_.insert(id.value());
        static_cast<void>(position);
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          inserted,
          "newly opened fake inode was already tracked");
        inserted_open_tracking = true;
    } else {
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          open_objects_.contains(id.value()),
          "referenced fake inode was not tracked as open");
    }

    if (creating) {
        try {
            auto created = create(*metadata.path, fake_file_kind::regular);
            if (!created) {
                const auto erased = open_objects_.erase(id.value());
                KWAQUE_INVARIANT(
                  fake_storage_transaction_invariant,
                  erased != 0,
                  "failed fake open lost its prepared tracking entry");
                return runtime::failure(created.error());
            }
            KWAQUE_INVARIANT(
              fake_storage_transaction_invariant,
              *created == id,
              "fake open created an unexpected object ID");
        } catch (...) {
            if (inserted_open_tracking) {
                static_cast<void>(open_objects_.erase(id.value()));
            }
            throw;
        }
        selected = find_inode(id);
    }

    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      selected != nullptr && selected->kind == fake_file_kind::regular,
      "fake open commit lost its regular file");
    if (metadata.open_options.truncate) {
        auto truncated = truncate(id, 0);
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          truncated.has_value(),
          "validated fake open truncate failed during commit");
    }

    ++selected->open_references;
    ++open_handles_;
    handle->reference_owned = true;
    if (open_slot) {
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          pending_opens_ != 0,
          "fake open commit lost its pending-handle reservation");
        --pending_opens_;
        open_slot = false;
    }
    return pending_open{
      std::move(native),
      std::move(statistics),
      flights_.under(metadata.path->bytes())};
}

void fake_file_system::observe_file_effect(std::uint64_t bytes, bool applied) {
    auto* operation = effect_operation_;
    if (operation == nullptr || operation->effect_observed) return;
    const auto effect = !applied ? 0U
                        : operation->configured_action
                            == runtime::fault_action::file_failure_after_prefix
                          ? 1U
                          : 2U;
    const std::array context{
      trace_context_field{
        trace_context_key::expected, operation->effect_generation},
      trace_context_field{trace_context_key::actual, operation->effect_epoch},
      trace_context_field{trace_context_key::detail, config_.device_scope}};
    auto observed = scheduler_->observe_effect(
      {.kind = operation->trace_kind,
       .domain = runtime::descriptor_for(operation->point)->id.value(),
       .stable_id = operation->id.value(),
       .coordinate_a = operation->object ? operation->object->value() : 0U,
       .coordinate_b = operation->effect_position,
       .value = applied ? bytes : 0U,
       .result = effect,
       .effect = trace_action::file_effect_applied},
      context,
      operation->effect_trace);
    if (!observed)
        throw runtime::detail::file_operation_exception{observed.error()};
    operation->effect_bytes = applied ? bytes : 0U;
    operation->effect_observed = true;
}

runtime::result<void> fake_file_system::observe_file_result(
  pending_operation& operation,
  const runtime::operation_error* error,
  std::uint32_t receipt) noexcept {
    auto detail = runtime::file_failure_detail::unknown;
    if (error != nullptr) {
        if (auto value = runtime::file_detail(*error); value) detail = *value;
    }
    const std::array context{
      trace_context_field{
        trace_context_key::expected, operation.effect_generation},
      trace_context_field{trace_context_key::actual, operation.effect_epoch},
      trace_context_field{trace_context_key::detail, config_.device_scope}};
    return scheduler_->observe_effect(
      {.kind = operation.trace_kind,
       .domain = runtime::descriptor_for(operation.point)->id.value(),
       .stable_id = operation.id.value(),
       .coordinate_a = operation.object ? operation.object->value() : 0U,
       .coordinate_b = operation.effect_position,
       .value = operation.effect_bytes,
       .result = (receipt << 16U) | (static_cast<std::uint32_t>(detail) << 8U)
                 | static_cast<std::uint32_t>(
                   error ? error->code() : errc::success),
       .effect = trace_action::file_operation_result},
      context,
      operation.result_trace);
}

runtime::result<fake_file_system::pending_value>
fake_file_system::apply_file_failure(pending_operation& operation) {
    const auto decision = operation.fault;
    auto* io = std::get_if<native_io_operation>(&operation.payload);
    if (io && io->generation != generation_)
        return runtime::failure(file_error(errc::aborted));
    auto failure = runtime::make_file_error(
      runtime::file_failure_code(decision.file_cause()), decision.file_cause());
    static_cast<void>(failure.add_context(
      runtime::operation_context_key::bytes, io ? io->requested_bytes : 0U));
    static_cast<void>(failure.add_context(
      runtime::operation_context_key::stable_id,
      operation.object ? operation.object->value() : 0U));
    static_cast<void>(failure.add_context(
      runtime::operation_context_key::sequence, operation.id.value()));
    if (
      decision.action() == runtime::fault_action::file_failure_before_effect) {
        if (io && io->intent) static_cast<void>(io->intent->retrieve());
        observe_file_effect(0, false);
        if (operation.kind == pending_kind::flush)
            forget_failed_flush(operation);
        return runtime::failure(failure);
    }
    const auto position = io ? io->position : 0U;
    const auto bytes = io ? io->requested_bytes : 0U;
    if (decision.action() == runtime::fault_action::file_failure_after_prefix) {
        const auto prefix = decision.file_prefix().value();
        if (operation.kind == pending_kind::write) {
            if (prefix >= bytes)
                return runtime::failure(file_error(errc::invalid_argument));
            io->requested_bytes = prefix;
        } else if (operation.kind == pending_kind::truncate) {
            const auto old = std::get<regular_file_state>(
                               find_inode(*operation.object)->state)
                               .visible_size;
            if (
              prefix <= std::min(old, position)
              || prefix >= std::max(old, position))
                return runtime::failure(file_error(errc::invalid_argument));
            io->position = prefix;
        } else
            return runtime::failure(file_error(errc::invalid_argument));
    }
    auto restore = seastar::defer(
      [&operation, io, position, bytes, decision] noexcept {
          operation.fault = decision;
          if (io) {
              io->position = position;
              io->requested_bytes = bytes;
          }
      });
    operation.fault = runtime::fault_decision{};
    auto applied = apply(operation);
    if (!applied) return applied;
    return runtime::failure(failure);
}

runtime::result<fake_file_system::pending_value>
fake_file_system::apply(pending_operation& operation) {
    assert_current();
    auto* io = std::get_if<native_io_operation>(&operation.payload);
    auto* metadata = std::get_if<metadata_operation>(&operation.payload);
    if (io != nullptr && io->generation != 0 && io->generation != generation_) {
        return runtime::failure(file_error(errc::aborted));
    }
    if (io != nullptr && io->intent) {
        static_cast<void>(io->intent->retrieve());
    }
    if (
      io != nullptr && io->requested_bytes != 0
      && operation.kind != pending_kind::bulk_read
      && (io->source != nullptr || io->destination != nullptr)) {
        const char* observed = io->source != nullptr ? io->source
                                                     : io->destination;
        const auto difference = std::mismatch(
          observed, observed + io->snapshot.size(), io->snapshot.get());
        KWAQUE_INVARIANT(
          fake_dma_buffer_invariant,
          difference.first == observed + io->snapshot.size(),
          "native DMA buffer changed before simulated completion");
    }
    if (operation.fault.action() == runtime::fault_action::error) {
        if (operation.kind == pending_kind::flush)
            forget_failed_flush(operation);
        return runtime::failure(file_error(errc::fault_injected));
    }
    if (operation.fault.action() == runtime::fault_action::partial_resize) {
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          operation.kind == pending_kind::truncate,
          "partial resize reached a non-truncate completion");
        if (operation.fault_a == 0) {
            return runtime::failure(file_error(errc::io_failure));
        }
        auto prepared = prepare_truncate(*operation.object, operation.fault_a);
        if (!prepared) {
            return runtime::failure(prepared.error());
        }
        operation.truncate_commit.emplace(std::move(*prepared));
        if (auto started = begin_partial_resize(operation.id); !started) {
            operation.truncate_commit.reset();
            return runtime::failure(started.error());
        }
        return pending_value{std::monostate{}};
    }
    if (
      operation.fault.action() == runtime::fault_action::crash
      || operation.kind == pending_kind::crash_control) {
        if (auto started = begin_crash(operation.id); !started) {
            return runtime::failure(started.error());
        }
        return pending_value{std::monostate{}};
    }

    switch (operation.kind) {
    case pending_kind::cursor_open: {
        auto& cursor = *metadata->cursor;
        auto object = lookup(*metadata->path);
        if (!object) return runtime::failure(object.error());
        if (find_inode(*object)->kind != fake_file_kind::directory)
            return runtime::failure(file_error(errc::not_a_directory));
        if (auto retained = retain_open_reference(*object); !retained)
            return runtime::failure(retained.error());
        cursor.object = *object;
        cursor.handle->reference_owned = true;
        cursor.opened = true;
        ++open_handles_;
        --pending_opens_;
        operation.open_slot = false;
        return pending_value{std::monostate{}};
    }
    case pending_kind::cursor_next: {
        if (metadata->cursor->handle->generation != generation_)
            return runtime::failure(file_error(errc::aborted));
        auto page = read_cursor_page(
          *metadata->cursor,
          metadata->page_limits,
          std::move(*metadata->page_reservation));
        metadata->page_reservation.reset();
        if (!page) return runtime::failure(page.error());
        return pending_value{std::move(*page)};
    }
    case pending_kind::cursor_sync: {
        auto result = sync_directory(*metadata->sync_cover);
        if (!result) return runtime::failure(result.error());
        return pending_value{std::monostate{}};
    }
    case pending_kind::cursor_close:
        release_handle_reference(
          *metadata->cursor->object, metadata->cursor->handle);
        return pending_value{std::monostate{}};
    case pending_kind::open: {
        auto opened = apply_open(*metadata, operation.open_slot);
        if (!opened) {
            return runtime::failure(opened.error());
        }
        return pending_value{std::move(*opened)};
    }
    case pending_kind::exists: {
        auto existing = lookup(*metadata->path);
        if (!existing && existing.error().code() != errc::not_found) {
            return runtime::failure(existing.error());
        }
        return pending_value{existing.has_value()};
    }
    case pending_kind::stat: {
        auto id = lookup(*metadata->path);
        if (!id) {
            return runtime::failure(id.error());
        }
        const auto* object = find_inode(*id);
        const auto size
          = object->kind == fake_file_kind::regular
              ? std::get<regular_file_state>(object->state).visible_size
              : 0U;
        return pending_value{runtime::file_status{
          .kind = object->kind == fake_file_kind::regular
                    ? runtime::file_kind::regular
                    : runtime::file_kind::directory,
          .size = byte_count{size},
          .device = config_.device_scope,
          .inode = id->value(),
          // The fake allocates a file's blocks as it is written or sized.
          .allocated = byte_count{size},
        }};
    }
    case pending_kind::space: {
        const auto sampled =
          [&] -> runtime::result<runtime::file_system_space> {
            const auto found = lookup(*metadata->path);
            if (!found) return runtime::failure(found.error());
            if (config_.space_error)
                return runtime::failure(file_error(*config_.space_error));
            if (config_.space_override) return *config_.space_override;
            const auto free = config_.logical_capacity.checked_sub(
              retained_capacity_);
            KWAQUE_INVARIANT(
              fake_storage_transaction_invariant,
              free.has_value(),
              "retained bytes exceeded configured capacity");
            // Every object, a file or a directory, takes one of its inodes.
            const std::uint64_t inodes = config_.maximum_objects;
            const std::uint64_t used = std::min<std::uint64_t>(
              objects_.size(), inodes);
            return runtime::file_system_space::make(
              config_.logical_capacity,
              *free,
              *free,
              false,
              inodes,
              inodes - used);
        }();
        trace_event_descriptor observation{
          .kind = trace_event_kind::filesystem,
          .domain = runtime::descriptor_for(
                      runtime::builtin_fault_point::filesystem_space)
                      ->id.value(),
          .stable_id = operation.id.value(),
          .effect = trace_action::filesystem_space_sampled};
        if (sampled) {
            observation.coordinate_a = sampled->capacity().value();
            observation.coordinate_b = sampled->free().value();
            observation.value = sampled->available().value();
            observation.result = sampled->read_only() ? 1U : 0U;
        } else {
            observation.result = UINT32_C(0x100)
                                 | static_cast<std::uint32_t>(
                                   sampled.error().code());
        }
        if (
          auto observed = scheduler_->observe_effect(
            observation, {}, metadata->space_trace);
          !observed)
            return runtime::failure(observed.error());
        if (!sampled) return runtime::failure(sampled.error());
        return pending_value{*sampled};
    }
    case pending_kind::list: {
        seastar::chunked_vector<runtime::directory_entry> entries;
        std::uint64_t name_bytes = 0;
        auto visited = visit_directory(
          *metadata->path,
          [&](std::string_view value, fake_object_id, fake_file_kind kind)
            -> runtime::result<void> {
              if (
                entries.size()
                  == metadata->listing_limits.maximum_entries.value()
                || value.size()
                     > metadata->listing_limits.maximum_name_bytes.value()
                         - name_bytes) {
                  return runtime::failure(file_error(errc::resource_exhausted));
              }
              auto name = runtime::file_name::make(value);
              if (!name) return runtime::failure(name.error());
              name_bytes += value.size();
              entries.push_back(
                runtime::directory_entry{
                  .name = std::move(*name),
                  .kind = kind == fake_file_kind::regular
                            ? runtime::file_kind::regular
                            : runtime::file_kind::directory});
              return {};
          });
        if (!visited) return runtime::failure(visited.error());
        auto listing = runtime::directory_listing::make(
          std::move(entries), metadata->listing_limits);
        if (!listing) {
            return runtime::failure(listing.error());
        }
        return pending_value{std::move(*listing)};
    }
    case pending_kind::create_directories: {
        std::vector<std::string> components = root_.components();
        seastar::chunked_vector<canonical_fake_path> missing;
        bool parent_missing = false;
        for (std::size_t index = root_.components().size();
             index < metadata->path->components().size();
             ++index) {
            components.push_back(metadata->path->components()[index]);
            std::string bytes{"/"};
            for (std::size_t component = 0; component < components.size();
                 ++component) {
                if (component != 0) {
                    bytes.push_back('/');
                }
                bytes.append(components[component]);
            }
            canonical_fake_path current{std::move(bytes), components};
            if (!parent_missing) {
                auto existing = lookup(current);
                if (existing) {
                    if (
                      find_inode(*existing)->kind
                      != fake_file_kind::directory) {
                        return runtime::failure(
                          file_error(errc::not_a_directory));
                    }
                    continue;
                }
                if (existing.error().code() != errc::not_found) {
                    return runtime::failure(existing.error());
                }
            }
            parent_missing = true;
            missing.push_back(std::move(current));
        }
        if (
          missing.size() > config_.maximum_objects - objects_.size()
          || (!missing.empty() && (object_ids_exhausted_ || missing.size() > std::numeric_limits<std::uint64_t>::max() - next_object_id_ + 1U))) {
            return runtime::failure(file_error(errc::resource_exhausted));
        }

        if (missing.empty()) {
            return pending_value{std::monostate{}};
        }

        const auto first_parent = lookup_parent(missing.front());
        if (!first_parent) {
            return runtime::failure(first_parent.error());
        }
        auto& first_parent_state = std::get<directory_state>(
          find_inode(*first_parent)->state);
        std::int64_t path_delta = directory_change_path_delta(
          first_parent_state, missing.front().components().back());
        for (std::size_t index = 1; index < missing.size(); ++index) {
            path_delta += static_cast<std::int64_t>(
              missing[index].components().back().size());
        }
        if (auto valid = validate_path_delta(path_delta); !valid) {
            return runtime::failure(valid.error());
        }

        if (config_.crash_policy) {
            if (
              missing.size() > config_.crash_policy->maximum_namespace_groups
                                 - namespace_history_.size()
              || missing.size() >= UINT64_MAX - next_namespace_sequence_)
                return runtime::failure(file_error(errc::resource_exhausted));
            std::int64_t names = path_delta;
            for (const auto& path : missing)
                names += static_cast<std::int64_t>(
                  path.components().back().size());
            if (auto valid = validate_path_delta(names); !valid)
                return runtime::failure(valid.error());
        }
        seastar::chunked_vector<fake_object_id> staged_ids;
        staged_ids.reserve(missing.size());
        objects_.reserve(objects_.size() + missing.size());
        try {
            auto value = next_object_id_;
            for (std::size_t index = 0; index < missing.size(); ++index) {
                const fake_object_id id{value};
                const auto [position, inserted] = objects_.try_emplace(
                  id.value(),
                  std::make_unique<inode>(
                    id,
                    fake_file_kind::directory,
                    std::variant<regular_file_state, directory_state>{
                      std::in_place_type<directory_state>}));
                static_cast<void>(position);
                KWAQUE_INVARIANT(
                  fake_directory_transaction_invariant,
                  inserted,
                  "recursive directory object ID was already present");
                try {
                    staged_ids.push_back(id);
                } catch (...) {
                    objects_.erase(id.value());
                    throw;
                }
                if (value != std::numeric_limits<std::uint64_t>::max()) {
                    ++value;
                }
            }
        } catch (...) {
            for (const auto id : staged_ids) {
                objects_.erase(id.value());
            }
            throw;
        }

        seastar::chunked_vector<std::unique_ptr<namespace_transaction>>
          histories;
        seastar::chunked_vector<prepared_directory_change> changes;
        try {
            changes.reserve(missing.size());
            for (std::size_t index = 0; index < missing.size(); ++index) {
                auto& parent_state
                  = index == 0 ? first_parent_state
                               : std::get<directory_state>(
                                   find_inode(staged_ids[index - 1U])->state);
                changes.emplace_back(
                  *this,
                  index == 0 ? *first_parent : staged_ids[index - 1U],
                  parent_state,
                  missing[index].components().back(),
                  staged_ids[index]);
                if (config_.crash_policy)
                    histories.push_back(
                      std::make_unique<namespace_transaction>(
                        *this,
                        namespace_change{
                          index == 0 ? *first_parent : staged_ids[index - 1U],
                          missing[index].components().back(),
                          std::nullopt,
                          staged_ids[index]},
                        std::nullopt,
                        next_namespace_sequence_ + index));
            }
            observe_file_effect(0);
        } catch (...) {
            histories.clear();
            changes.clear();
            for (const auto id : staged_ids) {
                objects_.erase(id.value());
            }
            throw;
        }

        for (auto& change : changes) {
            change.commit();
        }
        for (auto& history : histories)
            history->commit();
        const auto final_id = staged_ids.back().value();
        if (final_id == std::numeric_limits<std::uint64_t>::max()) {
            object_ids_exhausted_ = true;
        } else {
            next_object_id_ = final_id + 1U;
        }
        return pending_value{std::monostate{}};
    }
    case pending_kind::remove_file: {
        auto result = remove(*metadata->path, fake_file_kind::regular);
        if (!result) {
            return runtime::failure(result.error());
        }
        return pending_value{std::monostate{}};
    }
    case pending_kind::remove_directory: {
        auto result = remove(*metadata->path, fake_file_kind::directory);
        if (!result) {
            return runtime::failure(result.error());
        }
        return pending_value{std::monostate{}};
    }
    case pending_kind::rename: {
        auto result = rename(
          *metadata->path,
          *metadata->destination_path,
          metadata->rename_policy);
        if (!result) {
            return runtime::failure(result.error());
        }
        return pending_value{std::monostate{}};
    }
    case pending_kind::sync_directory: {
        // The directory the path named when the sync was asked for, as the
        // native sync opens it then.
        auto result = metadata->sync_cover
                        ? sync_directory(*metadata->sync_cover)
                        : sync_directory(*metadata->path);
        if (!result) {
            return runtime::failure(result.error());
        }
        return pending_value{std::monostate{}};
    }
    case pending_kind::read:
    case pending_kind::bulk_read: {
        auto length = io->requested_bytes;
        if (const auto cap = operation.fault.short_operation_bytes()) {
            length = std::min(length, cap->value());
        }
        const auto position = operation.fault.action()
                                  == runtime::fault_action::misdirect
                                ? operation.fault_a
                                : io->position;
        auto read_result = read(
          *operation.object,
          position,
          std::as_writable_bytes(
            std::span{io->destination, static_cast<std::size_t>(length)}));
        if (!read_result) {
            return runtime::failure(read_result.error());
        }
        if (
          operation.fault.action() == runtime::fault_action::corrupt
          && read_result->value() != 0) {
            io->destination[operation.fault_a % read_result->value()]
              ^= static_cast<char>(1U << operation.fault_b);
        }
        if (operation.kind == pending_kind::bulk_read) {
            io->snapshot.trim(static_cast<std::size_t>(read_result->value()));
            auto output = seastar::temporary_buffer<std::uint8_t>::
              maybe_unsafe_from_deleter(
                reinterpret_cast<std::uint8_t*>(io->snapshot.get_write()),
                io->snapshot.size(),
                io->snapshot.release());
            return pending_value{std::move(output)};
        }
        return pending_value{*read_result};
    }
    case pending_kind::write: {
        auto length = io->requested_bytes;
        bool report_full = false;
        if (const auto cap = operation.fault.short_operation_bytes()) {
            length = std::min(length, cap->value());
            // A zero native completion is failed forward progress, not an empty
            // model write.
            if (length == 0) {
                return pending_value{byte_count{0}};
            }
        } else if (
          operation.fault.action() == runtime::fault_action::torn_write) {
            length = operation.fault_a;
            report_full = true;
        }
        const auto position = operation.fault.action()
                                  == runtime::fault_action::misdirect
                                ? operation.fault_a
                                : io->position;
        const char* source = io->source;
        if (operation.fault.action() == runtime::fault_action::corrupt) {
            io->snapshot.get_write()[operation.fault_a] ^= static_cast<char>(
              1U << operation.fault_b);
            source = io->snapshot.get();
        }
        auto written = write(
          *operation.object,
          position,
          std::as_bytes(std::span{source, static_cast<std::size_t>(length)}));
        if (!written) {
            return runtime::failure(written.error());
        }
        // A write through a synchronized handle is durable when the device
        // completes it, before its caller is answered. One answered as failed
        // is left volatile.
        if (
          io->handle && io->handle->synchronous && written->value() != 0
          && operation.configured_action
               != runtime::fault_action::file_failure_after_prefix
          && operation.configured_action
               != runtime::fault_action::file_failure_after_effect) {
            if (
              auto synced = flush_written(
                *operation.object, position, written->value());
              !synced)
                return runtime::failure(synced.error());
        }
        return pending_value{
          report_full ? byte_count{io->requested_bytes} : *written};
    }
    case pending_kind::flush: {
        auto result = io->cover ? flush(*operation.object, *io->cover)
                                : flush(*operation.object, std::nullopt);
        if (!result) {
            return runtime::failure(result.error());
        }
        return pending_value{std::monostate{}};
    }
    case pending_kind::truncate: {
        auto result = truncate(*operation.object, io->position);
        if (!result) {
            return runtime::failure(result.error());
        }
        return pending_value{std::monostate{}};
    }
    case pending_kind::size: {
        const auto* object = find_inode(*operation.object);
        if (object == nullptr) {
            return runtime::failure(file_error(errc::not_found));
        }
        return pending_value{
          std::get<regular_file_state>(object->state).visible_size};
    }
    case pending_kind::close:
        release_handle_reference(*operation.object, io->handle);
        return pending_value{std::monostate{}};
    case pending_kind::crash_control:
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          false,
          "fake crash control bypassed crash preparation");
    case pending_kind::count:
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          false,
          "fake operation used the pending-kind sentinel");
    }
    return runtime::failure(file_error(errc::invariant_violation));
}

namespace {
// Whether what a listing or a directory sync failed with came after it opened
// its directory, as the native one does first: not an open's own refusal, nor
// an end before it ran.
bool opened_first(const runtime::operation_error& error) noexcept {
    const auto detail = runtime::file_detail(error).value_or(
      runtime::file_failure_detail::unknown);
    if (
      detail == runtime::file_failure_detail::descriptor_limit
      || detail == runtime::file_failure_detail::permission
      || detail == runtime::file_failure_detail::admission_not_dispatched)
        return false;
    switch (error.code()) {
    case errc::not_found:
    case errc::not_a_directory:
    case errc::aborted:
    case errc::closed:
        return false;
    default:
        return true;
    }
}
} // namespace

void fake_file_system::finish(
  pending_operation& operation,
  runtime::result<pending_value> result,
  bool resolve) {
    assert_current();
    if (!resolve) {
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          operation.phase == pending_phase::queued,
          "fake operation reached the parked state from an invalid phase");
        if (result) {
            if (auto* opened = std::get_if<pending_open>(&*result)) {
                std::get<metadata_operation>(operation.payload)
                  .parked_open.emplace(std::move(*opened));
            }
        }
        operation.phase = pending_phase::parked;
        ++parked_operations_;
        ++parked_by_kind_[static_cast<std::size_t>(operation.kind)];
        operation_changed_.broadcast();
        return;
    }
    if (operation.phase == pending_phase::parked) {
        const auto index = static_cast<std::size_t>(operation.kind);
        KWAQUE_INVARIANT(
          fake_storage_transaction_invariant,
          parked_operations_ != 0 && parked_by_kind_[index] != 0,
          "fake completion lost parked-operation accounting");
        --parked_operations_;
        --parked_by_kind_[index];
        operation_changed_.broadcast();
    }
    const auto id = operation.id.value();
    auto completion = std::move(operation.completion);
    const auto accounted_bytes = operation.accounted_bytes;
    const auto accounted_path_bytes = operation.accounted_path_bytes;
    const auto kind = operation.kind;
    const bool open_slot = operation.open_slot;
    const auto object = operation.object;
    release_flush_cover(operation);
    auto cover = take_sync_cover(operation);
    const auto erased = pending_.erase(id);
    KWAQUE_INVARIANT(
      fake_storage_transaction_invariant,
      erased,
      "completed fake operation disappeared during cleanup");
    --pending_operations_;
    pending_reads_ -= is_read_operation(kind);
    pending_writes_ -= is_write_operation(kind);
    pending_bytes_ = *pending_bytes_.checked_sub(accounted_bytes);
    pending_path_bytes_ -= accounted_path_bytes;
    if (open_slot) {
        --pending_opens_;
    }
    if (object) {
        --find_inode(*object)->pending_references;
        collect_unreachable(*object);
    }
    release_sync_cover(cover);
    if (
      kind == pending_kind::open || kind == pending_kind::cursor_open
      || kind == pending_kind::list || kind == pending_kind::sync_directory) {
        const bool then_works = kind == pending_kind::list
                                || kind == pending_kind::sync_directory;
        if (result || (then_works && opened_first(result.error())))
            descriptor_short_since_.reset();
        else if (
          !descriptor_short_since_
          && runtime::file_detail(result.error())
               == runtime::file_failure_detail::descriptor_limit)
            descriptor_short_since_ = scheduler_->now();
    }
    completion.set_value(std::move(result));
    if (
      state_ == fake_file_system_state::stopping && pending_operations_ == 0) {
        finish_stop();
    }
}

void fake_file_system::release_flush_cover(
  const pending_operation& operation) noexcept {
    if (operation.truncate_commit) --partial_resizes_;
    const auto* io = std::get_if<native_io_operation>(&operation.payload);
    if (io == nullptr || !io->cover || io->cover->copied) return;
    --std::get<regular_file_state>(find_inode(*operation.object)->state)
        .uncopied_covers;
}

std::optional<fake_file_system::directory_cover>
fake_file_system::take_sync_cover(pending_operation& operation) noexcept {
    auto* metadata = std::get_if<metadata_operation>(&operation.payload);
    if (metadata == nullptr || !metadata->sync_cover) return std::nullopt;
    return std::exchange(metadata->sync_cover, std::nullopt);
}

void fake_file_system::release_sync_cover(
  const std::optional<directory_cover>& cover) {
    if (!cover) return;
    // A cover with no copy holds nothing but its directory's count, which
    // goes with the directory if the operation's finish collected it.
    if (!cover->copied) {
        if (auto* directory = find_inode(cover->directory))
            --std::get<directory_state>(directory->state).uncopied_covers;
        return;
    }
    for (const auto& [name, child] : cover->unsynced) {
        static_cast<void>(name);
        if (!child) continue;
        --find_inode(*child)->pending_references;
        collect_unreachable(*child);
    }
}

void fake_file_system::collect_unreachable(fake_object_id candidate) {
    if (crash_) return;
    collection_worklist_.reset();
    collection_worklist_.push_back(candidate.value());
    seastar::chunked_vector<std::uint64_t> none;
    collect_unreachable_from(std::move(none));
}

void fake_file_system::collect_unreachable_from(
  seastar::chunked_vector<std::uint64_t> pending) {
    if (crash_) return;
    if (!pending.empty()) {
        collection_worklist_.reset();
        for (const auto id : pending) {
            collection_worklist_.push_back(id);
        }
    }
    for (std::size_t index = 0; index < collection_worklist_.size(); ++index) {
        const auto found = objects_.find(collection_worklist_[index]);
        if (found == objects_.end()) {
            continue;
        }
        auto& object = *found->second;
        if (
          object.id.value() == 1 || object.visible_links != 0
          || object.durable_links != 0 || object.open_references != 0
          || object.pending_references != 0 || object.history_references != 0) {
            continue;
        }
        if (object.kind == fake_file_kind::regular) {
            retained_capacity_ = byte_count{
              retained_capacity_.value()
              - retained_size(std::get<regular_file_state>(object.state))};
        } else {
            const auto& directory = std::get<directory_state>(object.state);
            for (const auto& [name, child_id] : directory.durable) {
                retained_path_bytes_ -= name.size();
                auto* child = find_inode(child_id);
                --child->durable_links;
                if (!directory.unsynced.contains(name)) {
                    --child->visible_links;
                }
                if (
                  child->visible_links == 0 && child->durable_links == 0
                  && child->open_references == 0
                  && child->pending_references == 0
                  && child->history_references == 0) {
                    collection_worklist_.push_back(child_id.value());
                }
            }
            for (const auto& [name, replacement] : directory.unsynced) {
                retained_path_bytes_ -= name.size();
                if (!replacement) {
                    continue;
                }
                auto* child = find_inode(*replacement);
                --child->visible_links;
                if (
                  child->visible_links == 0 && child->durable_links == 0
                  && child->open_references == 0
                  && child->pending_references == 0
                  && child->history_references == 0) {
                    collection_worklist_.push_back(replacement->value());
                }
            }
        }
        clear_dirty(object);
        objects_.erase(found);
    }
}

} // namespace kwaque::simulation
