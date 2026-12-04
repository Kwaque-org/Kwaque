#pragma once

#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/storage/device_latch.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_paths.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/gate.hh>
#include <seastar/util/defer.hh>

#include <algorithm>
#include <exception>
#include <optional>
#include <type_traits>
#include <utility>

namespace kwaque::storage {
template<runtime::file_system_backend Backend>
class local_file_publisher;
// The temporaries one publication of a generation tries, each under its own
// attempt number: one an interrupted attempt left is passed over for the
// next, so a publication whose every attempt was left is refused until a
// start removes them.
inline constexpr std::uint8_t local_publication_attempts = 64;
enum class local_publication_stage : std::uint8_t {
    none,
    parent_open,
    temporary_open,
    written,
    file_synced,
    file_closed,
    renamed,
    directory_synced
};
enum class local_publication_disposition : std::uint8_t {
    untouched,
    uncertain,
    durable
};
namespace detail {
inline bool
publication_admission_pressure(runtime::operation_error error) noexcept {
    if (
      error.code() != errc::queue_full
      && error.code() != errc::resource_exhausted)
        return false;
    return error.operation() == runtime::operation_kind::resource
           || runtime::file_detail(error)
                == runtime::file_failure_detail::admission_not_dispatched;
}
} // namespace detail
struct local_publication_outcome final {
    local_publication_outcome() = default;
    explicit local_publication_outcome(
      workload_reservation reservation) noexcept
      : reservation_(std::move(reservation)) {}
    local_publication_stage stage{local_publication_stage::none};
    local_publication_disposition disposition{
      local_publication_disposition::untouched};
    runtime::first_failure failure;
    // Explicit pressure at the producer entrance, before starting operations.
    // The first error alone cannot establish this after native I/O or cleanup.
    bool admission_rejected{false};
    // Refused for want of space or quota before its temporary was written
    // whole, with no rename attempted, and with the temporary it made
    // unlinked: nothing of it is visible and the target is untouched, so the
    // publisher is not fenced, and the same publication asked again once
    // there is room publishes as though this attempt never was. A temporary
    // a crash brings back is removed by the next start, as any other.
    bool space_refused{false};
    // Publication may have created a temp that survives/reappears after a
    // crash, including when exclusive open returned an error. A visible unlink
    // alone does not discharge this debt. Collisions are not owned temps.
    // Only externally reconciled ownership authorizes later cleanup.
    std::optional<runtime::file_name> temporary;
    bool temporary_may_exist{false};
    [[nodiscard]] byte_count charged_bytes() const noexcept {
        return reservation_ ? reservation_->bytes() : byte_count{};
    }

private:
    template<runtime::file_system_backend Backend>
    friend class local_file_publisher;
    // Retained diagnostic/path ownership cannot bypass admission by keeping
    // an unbounded collection of completed outcomes.
    std::optional<workload_reservation> reservation_;
};
struct local_publication_target final {
    local_store_context owner;
    // Externally owned configured root; inspection cannot escape this boundary.
    runtime::file_path root;
    runtime::file_path parent;
    runtime::file_name name;
    runtime::file_rename_policy policy;
    // Independently observed current generation, under exclusive namespace
    // ownership. No current value means create, which requires no-replace.
    std::optional<local_publication_generation> current;
    bool operator==(const local_publication_target&) const = default;
};
struct local_publication_request final {
    local_store_context owner;
    local_publication_generation generation;
    std::optional<local_publication_generation> expected_current;
};
// The handle credits one publication holds: its temporary's, and its parent
// directory's.
inline constexpr std::uint32_t publication_handles = 2;

struct local_publication_limits final {
    byte_count maximum_bytes{64_KiB};
    // Caller-qualified frame/control allowance in addition to payload,
    // native write backing and the bounded path allocations charged below.
    byte_count execution_bytes{64_KiB};
};

// What a publisher's prepare() reserves for `working_bytes` under `limits`.
[[nodiscard]] inline runtime::result<byte_count> local_publication_charge(
  const workload_budget& budget,
  byte_count working_bytes,
  local_publication_limits limits = {}) {
    if (
      limits.maximum_bytes.value() == 0
      || limits.maximum_bytes > byte_count{64_KiB}
      || limits.execution_bytes.value() == 0
      || limits.execution_bytes
           > byte_count{maximum_contiguous_allocation_bytes}
      || working_bytes < byte_count{64_KiB}
      || working_bytes > byte_count{4_MiB})
        return runtime::failure(detail::path_error(errc::invalid_argument));
    auto path = budget.allocation_charge(
      byte_count{runtime::maximum_file_path_bytes + 1});
    if (!path) return runtime::failure(path.error());
    // The cold publication path installs a single physical write slot.
    // Its staging plus short-write recovery can each use one maximum
    // served allocation, independently of a temporary's native geometry.
    const byte_count write_credit{2 * maximum_contiguous_allocation_bytes};
    return byte_count{
      working_bytes.value() + limits.execution_bytes.value()
      + write_credit.value() + 8U * path->value()};
}

// One externally owned namespace target. The caller supplies already validated
// encoded bytes and dependencies, and holds its mutable-state serialization
// from snapshot selection through publish completion/in-memory installation.
// The parent chain is already durably established under that owner; this
// helper neither creates ancestors nor establishes mount/lock ownership.
// This owner rejects overlap without queuing and fences after uncertain
// effects. Join publish/close in the enclosing operation_scope before stopping
// Backend; release returned outcomes before stopping their workload owner.
template<runtime::file_system_backend Backend>
class local_file_publisher final : public runtime::shard_affine {
public:
    local_file_publisher(
      Backend& files,
      workload_budget& budget,
      local_publication_target target,
      local_publication_limits limits = {})
      : files_(files)
      , budget_(budget)
      , target_(std::move(target))
      , limits_(limits) {}
    local_file_publisher(const local_file_publisher&) = delete;
    local_file_publisher& operator=(const local_file_publisher&) = delete;
    ~local_file_publisher() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-PUBLICATION-DRAINED"},
          closed_,
          "publisher destroyed before joined close");
    }

    // What prepare() reserves for `working_bytes` under `limits`, for whoever
    // holds it ready to fund one: see prepare(workload_reservation, ...).
    [[nodiscard]] static runtime::result<byte_count> prepared_charge(
      const workload_budget& budget,
      byte_count working_bytes,
      local_publication_limits limits = {}) {
        return local_publication_charge(budget, working_bytes, limits);
    }
    // The latch of the target's device that its owner shares with every
    // owner there (device_latch): from here each write-side step of a
    // publication that fails the device, the temporary's making, its write,
    // its sync, the rename, the directory's sync and the temporary's
    // unlink, is kept there in the step that observes it. The inspections
    // and the directory's open are reads, and a failed read loses nothing
    // the device took.
    void share_device_latch(device_latch_ptr latch) noexcept {
        assert_current();
        latch_ = std::move(latch);
    }

    // Reserve before accepting work that must later publish. The namespace
    // owner keeps this parent stable until joined close. In addition to memory
    // and handle credits, keep the parent directory open, so its sync after
    // the rename needs no admission of any kind.
    // A returned outcome keeps the allowance occupied until it is released;
    // later publications cannot multiply retained metadata using one grant.
    [[nodiscard]] seastar::future<runtime::result<void>>
    prepare(byte_count working_bytes, codec::cooperative_work& admission) {
        assert_current();
        if (closing_ || closed_ || fenced_)
            co_return runtime::failure(detail::path_error(errc::closed));
        if (busy_ || prepared_)
            co_return runtime::failure(detail::path_error(errc::queue_full));
        auto charge = prepared_charge(budget_, working_bytes, limits_);
        if (!charge) co_return runtime::failure(charge.error());
        auto held = budget_.try_reserve(*charge);
        if (!held) co_return runtime::failure(held.error());
        if (
          auto handles = held->try_acquire_handles(publication_handles);
          !handles)
            co_return runtime::failure(handles.error());
        co_return co_await prepare_funded(
          std::move(*held), working_bytes, admission, false);
    }
    // The same, funded by `held`: an exclusive grant of this budget of at
    // least prepared_charge(), holding publication_handles credits, which
    // whoever funds it reserved before it was needed. The grant stays here
    // through close, and release_prepared() then gives it back unchanged.
    [[nodiscard]] seastar::future<runtime::result<void>> prepare(
      workload_reservation held,
      byte_count working_bytes,
      codec::cooperative_work& admission) {
        assert_current();
        if (closing_ || closed_ || fenced_)
            co_return runtime::failure(detail::path_error(errc::closed));
        if (busy_ || prepared_)
            co_return runtime::failure(detail::path_error(errc::queue_full));
        auto charge = prepared_charge(budget_, working_bytes, limits_);
        if (!charge) co_return runtime::failure(charge.error());
        if (
          !budget_.owns(held) || !held.exclusive()
          || held.retained_bytes() < *charge)
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
        co_return co_await prepare_funded(
          std::move(held), working_bytes, admission, true);
    }
    // Once closed, the grant a funded prepare() was given, for its funder
    // to keep; none for one this publisher reserved itself, or while an
    // outcome still holds a share of it.
    [[nodiscard]] std::optional<workload_reservation>
    release_prepared() noexcept {
        assert_current();
        if (!closed_ || !funded_ || !prepared_ || !prepared_->exclusive())
            return std::nullopt;
        auto grant = std::move(prepared_);
        prepared_.reset();
        return grant;
    }

    [[nodiscard]] seastar::future<local_publication_outcome> publish(
      local_publication_request request,
      bytes::fragmented_buffer payload,
      codec::cooperative_work& admission) {
        return publish(
          request, std::move(payload), admission, immediately_ready{});
    }
    // As above, but the rename that makes the record current first awaits
    // `ready`, which runs while the temporary is written and flushed: a
    // dependency the record must not be visible before. A failed dependency
    // leaves the target untouched and removes the temporary.
    template<typename Ready>
    requires std::same_as<
               std::invoke_result_t<Ready&>,
               seastar::future<runtime::result<void>>>
             && std::is_nothrow_move_constructible_v<Ready>
    [[nodiscard]] seastar::future<local_publication_outcome> publish(
      local_publication_request request,
      bytes::fragmented_buffer payload,
      codec::cooperative_work& admission,
      Ready ready) {
        auto final = validate_request(request);
        if (!final) return reject(final.error());
        if (
          payload.empty() || payload.size() > limits_.maximum_bytes
          || payload.fragment_count() > 1024)
            return reject(detail::path_error(errc::invalid_argument));
        auto write_backing = budget_.allocation_charge(payload.size());
        auto paths = path_charge();
        if (!write_backing) return reject(write_backing.error());
        if (!paths) return reject(paths.error());
        auto reservation = prepared_
                             ? prepared_buffer(payload)
                             : budget_.try_reserve_buffer(
                                 payload,
                                 byte_count{
                                   limits_.execution_bytes.value()
                                   + write_backing->value() + paths->value()});
        if (!reservation) return reject(reservation.error());
        if (!prepared_) {
            if (
              auto handles = reservation->try_acquire_handles(
                publication_handles);
              !handles)
                return reject(handles.error());
        }
        const auto size = payload.size();
        return publish_owned(
          request,
          buffer_writer{std::move(payload)},
          size,
          std::move(*final),
          admission,
          std::move(*reservation),
          prepared_ ? prepared_write_credit_ : *write_backing,
          operations_.hold(),
          std::move(ready));
    }
    // Stream one page of at most 64 KiB per write into a new immutable file.
    // The writer joins each write; file_bytes is the complete file extent.
    // The named writer remains alive through the joined call. Its live buffers,
    // decoder metadata and captures are covered by working_bytes; native
    // write backing, paths, handles and execution are admitted separately.
    // Zero length is intentional for an empty page-only retry bundle.
    template<typename Writer>
    requires std::same_as<
               std::invoke_result_t<
                 Writer&,
                 runtime::file&,
                 codec::cooperative_work&>,
               seastar::future<runtime::result<void>>>
             && std::is_nothrow_move_constructible_v<Writer>
    [[nodiscard]] seastar::future<local_publication_outcome> publish_stream(
      local_publication_request request,
      Writer writer,
      byte_count file_bytes,
      byte_count working_bytes,
      codec::cooperative_work& admission) {
        static_assert(sizeof(Writer) <= 8_KiB);
        auto final = validate_request(request);
        if (!final) return reject(final.error());
        if (
          target_.policy != runtime::file_rename_policy::no_replace
          || target_.current || file_bytes.value() > 257U * 64_KiB
          || working_bytes.value() < 64_KiB || working_bytes.value() > 4_MiB)
            return reject(detail::path_error(errc::invalid_argument));
        auto backing = budget_.allocation_charge(byte_count{64_KiB});
        auto paths = path_charge();
        if (!backing) return reject(backing.error());
        if (!paths) return reject(paths.error());
        auto reservation = prepared_
                             ? prepared_reservation(working_bytes)
                             : budget_.try_reserve(
                                 byte_count{
                                   working_bytes.value()
                                   + limits_.execution_bytes.value()
                                   + backing->value() + paths->value()});
        if (!reservation) return reject(reservation.error());
        if (!prepared_) {
            if (
              auto handles = reservation->try_acquire_handles(
                publication_handles);
              !handles)
                return reject(handles.error());
        }
        return publish_owned(
          request,
          std::move(writer),
          file_bytes,
          std::move(*final),
          admission,
          std::move(*reservation),
          prepared_ ? prepared_write_credit_ : *backing,
          operations_.hold(),
          immediately_ready{});
    }
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        assert_current();
        if (closed_) co_return close_failure_.outcome();
        if (closing_)
            co_return runtime::failure(
              runtime::make_file_error(
                errc::queue_full,
                runtime::file_failure_detail::admission_not_dispatched));
        closing_ = true;
        co_await operations_.close();
        if (prepared_parent_) {
            try {
                close_failure_.observe(co_await prepared_parent_->close());
            } catch (...) {
                close_failure_.observe(std::current_exception());
            }
            prepared_parent_.reset();
        }
        // A funded grant goes back to its funder: see release_prepared().
        if (!funded_) prepared_.reset();
        closed_ = true;
        co_return close_failure_.outcome();
    }
    [[nodiscard]] bool fenced() const noexcept {
        assert_current();
        return fenced_;
    }
    [[nodiscard]] runtime::result<void>
    validate_prepared_target(const local_publication_target& target) const {
        assert_current();
        if (closed_ || closing_ || fenced_)
            return runtime::failure(detail::path_error(errc::closed));
        if (!prepared_ || target_ != target)
            return runtime::failure(detail::path_error(errc::wrong_context));
        if (busy_ || !prepared_->exclusive())
            return runtime::failure(
              runtime::make_file_error(
                errc::queue_full,
                runtime::file_failure_detail::admission_not_dispatched));
        return {};
    }
    [[nodiscard]] byte_count prepared_bytes() const noexcept {
        assert_current();
        return prepared_ ? prepared_->bytes() : byte_count{};
    }

private:
    seastar::future<runtime::result<void>> prepare_funded(
      workload_reservation held,
      byte_count working_bytes,
      codec::cooperative_work& admission,
      bool funded) {
        auto allocation = byte_count{maximum_contiguous_allocation_bytes};
        while (!budget_.allocation_charge(allocation) && allocation.value() > 1)
            allocation = byte_count{allocation.value() / 2};
        if (!budget_.allocation_charge(allocation))
            co_return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        auto holder = operations_.hold();
        busy_ = true;
        auto idle = seastar::defer([this] noexcept { busy_ = false; });
        auto inspected = co_await inspect_local_path(
          files_,
          target_.root,
          target_.parent,
          runtime::file_kind::directory,
          admission);
        if (!inspected) co_return inspected;
        auto parent = co_await files_.open_directory(target_.parent);
        if (!parent) co_return runtime::failure(parent.error());
        prepared_parent_.emplace(std::move(*parent));
        prepared_.emplace(std::move(held));
        funded_ = funded;
        prepared_working_ = working_bytes;
        prepared_write_credit_ = byte_count{
          2 * maximum_contiguous_allocation_bytes};
        prepared_write_allocation_ = allocation;
        co_return runtime::result<void>{};
    }
    runtime::result<workload_reservation>
    prepared_reservation(byte_count working) {
        if (working > prepared_working_)
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        return prepared_->share();
    }
    runtime::result<workload_reservation>
    prepared_buffer(const bytes::fragmented_buffer& payload) {
        // Same served-allocation accounting as the ordinary buffer entrance.
        auto cost = budget_.buffer_charge(payload);
        if (!cost) return runtime::failure(cost.error());
        return prepared_reservation(*cost);
    }
    static seastar::future<local_publication_outcome>
    reject(runtime::operation_error error) {
        local_publication_outcome result;
        result.failure.observe(error);
        result.admission_rejected = detail::publication_admission_pressure(
          error);
        return seastar::make_ready_future<local_publication_outcome>(
          std::move(result));
    }
    runtime::result<runtime::file_path>
    validate_request(const local_publication_request& request) const {
        assert_current();
        if (closing_ || closed_ || fenced_)
            return runtime::failure(detail::path_error(errc::closed));
        // A prior returned outcome may still own diagnostics backed by this
        // grant. Sharing it again would fund unrelated retained owners twice.
        if (busy_ || (prepared_ && !prepared_->exclusive()))
            return runtime::failure(
              runtime::make_file_error(
                errc::queue_full,
                runtime::file_failure_detail::admission_not_dispatched));
        if (
          request.owner != target_.owner
          || request.expected_current != target_.current)
            return runtime::failure(detail::path_error(errc::wrong_context));
        if (
          !request.generation.is_valid()
          || (target_.current && !target_.current->is_valid())
          || (target_.current && request.generation <= *target_.current)
          || (!target_.current && target_.policy != runtime::file_rename_policy::no_replace)
          || (target_.policy != runtime::file_rename_policy::replace && target_.policy != runtime::file_rename_policy::no_replace)
          || limits_.maximum_bytes.value() == 0
          || limits_.maximum_bytes.value() > 64_KiB
          || limits_.execution_bytes.value() == 0
          || limits_.execution_bytes.value()
               > maximum_contiguous_allocation_bytes)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        if (auto valid = validate_local_path(target_.parent); !valid)
            return runtime::failure(valid.error());
        auto final = local_child_path(target_.parent, target_.name);
        if (!final) return final;
        auto last = local_temporary_name(target_.name, request.generation, 63);
        if (!last) return runtime::failure(last.error());
        auto path = local_child_path(target_.parent, *last);
        if (!path) return runtime::failure(path.error());
        return final;
    }
    runtime::result<byte_count> path_charge() const {
        auto cost = budget_.allocation_charge(
          byte_count{runtime::maximum_file_path_bytes + 1});
        if (!cost) return runtime::failure(cost.error());
        return byte_count{8U * cost->value()};
    }
    runtime::result<byte_count>
    write_charge(const runtime::file& file, byte_count size) const {
        auto geometry = file.geometry();
        if (!geometry) return runtime::failure(geometry.error());
        std::uint64_t maximum = 0;
        // Stream callbacks may write at nonzero/unaligned positions. Cover the
        // larger of the parallel aligned window and serial boundary recovery.
        for (auto position : {std::uint64_t{0}, std::uint64_t{1}}) {
            const auto layout = geometry->write_buffers(
              runtime::file_position{position}, size);
            if (!layout.allocations) continue;
            auto charge = budget_.allocation_charge(layout.allocation_bytes);
            if (!charge) return runtime::failure(charge.error());
            maximum = std::max(maximum, charge->value() * layout.allocations);
        }
        return byte_count{maximum};
    }
    struct immediately_ready final {
        seastar::future<runtime::result<void>> operator()() const {
            return seastar::make_ready_future<runtime::result<void>>();
        }
    };
    struct buffer_writer final {
        bytes::fragmented_buffer payload;
        seastar::future<runtime::result<void>>
        operator()(runtime::file& file, codec::cooperative_work&) {
            const auto size = payload.size();
            auto written = co_await file.write(
              runtime::file_position{}, std::move(payload));
            if (!written) co_return runtime::failure(written.error());
            if (*written != size)
                co_return runtime::failure(
                  detail::path_error(errc::io_failure));
            co_return runtime::result<void>{};
        }
    };
    template<typename Writer, typename Ready>
    seastar::future<local_publication_outcome> publish_owned(
      local_publication_request request,
      Writer writer,
      byte_count size,
      runtime::file_path final,
      codec::cooperative_work& admission,
      workload_reservation reservation,
      byte_count write_credit,
      seastar::gate::holder holder,
      Ready ready) {
        busy_ = true;
        auto idle = seastar::defer([this] noexcept { busy_ = false; });
        static_cast<void>(reservation);
        static_cast<void>(holder);
        local_publication_outcome output;
        output.reservation_.emplace(std::move(reservation));
        seastar::abort_source execution_abort;
        codec::cooperative_work execution{admission.policy(), execution_abort};
        std::optional<typename Backend::directory_cursor_type> parent;
        std::optional<runtime::file> temporary;
        std::optional<workload_reservation> write_memory;
        std::optional<runtime::file::metadata_reservation> barrier;
        std::optional<runtime::file_path> temp_path;
        bool started = false, owned_temp = false, rename_attempted = false;
        try {
            do {
                auto inspected = co_await inspect_local_path(
                  files_,
                  target_.root,
                  target_.parent,
                  runtime::file_kind::directory,
                  admission);
                if (!inspected) {
                    output.failure.observe(inspected);
                    break;
                }
                inspected = co_await inspect_local_path(
                  files_,
                  target_.root,
                  final,
                  runtime::file_kind::regular,
                  admission,
                  !target_.current);
                if (!inspected) {
                    output.failure.observe(inspected);
                    break;
                }
                if (!prepared_parent_) {
                    auto directory = co_await files_.open_directory(
                      target_.parent);
                    if (!directory) {
                        output.failure.observe(directory);
                        break;
                    }
                    parent.emplace(std::move(*directory));
                }
                output.stage = local_publication_stage::parent_open;
                for (std::uint8_t attempt = 0;
                     attempt != local_publication_attempts;
                     ++attempt) {
                    auto room = co_await execution.admit(
                      byte_count{16_KiB}, item_count{16});
                    if (!room) {
                        output.failure.observe(
                          detail::path_error(room.error().code()));
                        break;
                    }
                    if (auto ready = execution.poll(); !ready) {
                        output.failure.observe(
                          detail::path_error(ready.error().code()));
                        break;
                    }
                    if (!started) {
                        auto ready = admission.poll();
                        if (!ready) {
                            output.failure.observe(
                              detail::path_error(ready.error().code()));
                            break;
                        }
                    }
                    output.temporary = local_temporary_name(
                                         target_.name,
                                         request.generation,
                                         attempt)
                                         .value();
                    temp_path = local_child_path(
                                  target_.parent, *output.temporary)
                                  .value();
                    started = true;
                    output.temporary_may_exist = true;
                    auto opened = latched(
                      latch_,
                      co_await files_.open(
                        *temp_path,
                        {.access = runtime::file_access::read_write,
                         .create = true,
                         .exclusive = true}));
                    if (!opened) {
                        if (opened.error().code() == errc::already_exists) {
                            output.temporary_may_exist = false;
                            started = false;
                            continue;
                        }
                        const auto cause = runtime::file_detail(opened.error());
                        if (
                          cause
                          && *cause
                               == runtime::file_failure_detail::
                                 admission_not_dispatched) {
                            output.temporary_may_exist = false;
                            started = false;
                        }
                        output.failure.observe(opened);
                        break;
                    }
                    temporary.emplace(std::move(*opened));
                    owned_temp = true;
                    output.stage = local_publication_stage::temporary_open;
                    break;
                }
                if (!temporary) {
                    if (!output.failure.failed())
                        output.failure.observe(
                          detail::path_error(errc::resource_exhausted));
                    break;
                }
                // Both the single payload and each streamed page are bounded
                // by 64 KiB. Total file length is not one write's staging size.
                if (prepared_) {
                    auto limited = temporary->limit_write_allocation(
                      prepared_write_allocation_);
                    if (!limited) {
                        output.failure.observe(limited);
                        break;
                    }
                    limited = temporary->limit_write_concurrency(1);
                    if (!limited) {
                        output.failure.observe(limited);
                        break;
                    }
                }
                auto native_memory = write_charge(
                  *temporary, std::min(size, byte_count{64_KiB}));
                if (!native_memory) {
                    output.failure.observe(native_memory);
                    break;
                }
                if (*native_memory > write_credit) {
                    if (prepared_) {
                        output.failure.observe(
                          detail::path_error(errc::resource_exhausted));
                        break;
                    }
                    auto extra = budget_.try_reserve(
                      byte_count{
                        native_memory->value() - write_credit.value()});
                    if (!extra) {
                        output.failure.observe(extra);
                        break;
                    }
                    write_memory.emplace(std::move(*extra));
                }
                auto unit = temporary->try_reserve_metadata();
                if (!unit) {
                    output.failure.observe(unit);
                    break;
                }
                barrier.emplace(std::move(*unit));
                auto written = latched(
                  latch_, co_await writer(*temporary, execution));
                if (!written) {
                    output.failure.observe(written);
                    break;
                }
                if constexpr (!std::same_as<Writer, buffer_writer>) {
                    auto actual = co_await temporary->size();
                    if (!actual) {
                        output.failure.observe(actual);
                        break;
                    }
                    if (*actual != size.value()) {
                        output.failure.observe(
                          detail::path_error(errc::io_failure));
                        break;
                    }
                }
                output.stage = local_publication_stage::written;
                auto synced = latched(
                  latch_, co_await temporary->flush(*barrier));
                if (!synced) {
                    output.failure.observe(synced);
                    break;
                }
                output.stage = local_publication_stage::file_synced;
                barrier.reset();
                auto closed = co_await temporary->close();
                temporary.reset();
                if (!closed) {
                    output.failure.observe(closed);
                    break;
                }
                output.stage = local_publication_stage::file_closed;
                auto dependency = co_await ready();
                if (!dependency) {
                    output.failure.observe(dependency);
                    break;
                }
                rename_attempted = true;
                output.disposition = local_publication_disposition::uncertain;
                auto renamed = latched(
                  latch_,
                  co_await files_.rename(*temp_path, final, target_.policy));
                if (!renamed) {
                    const auto detail = runtime::file_detail(renamed.error());
                    if ((detail && *detail == runtime::file_failure_detail::admission_not_dispatched)
                        || (target_.policy == runtime::file_rename_policy::no_replace && renamed.error().code() == errc::already_exists))
                        output.disposition
                          = local_publication_disposition::untouched;
                    output.failure.observe(renamed);
                    break;
                }
                output.stage = local_publication_stage::renamed;
                synced = latched(
                  latch_,
                  co_await (
                    prepared_parent_ ? prepared_parent_->sync()
                                     : parent->sync()));
                if (!synced) {
                    output.failure.observe(synced);
                    break;
                }
                output.stage = local_publication_stage::directory_synced;
                output.disposition = local_publication_disposition::durable;
                output.temporary_may_exist = false;
                target_.current = request.generation;
            } while (false);
        } catch (...) {
            output.failure.observe(std::current_exception());
        }
        barrier.reset();
        if (temporary) {
            try {
                output.failure.observe(co_await temporary->close());
            } catch (...) {
                output.failure.observe(std::current_exception());
            }
        }
        bool removed_temp = !owned_temp;
        if (owned_temp && !rename_attempted) {
            try {
                auto removed = latched(
                  latch_, co_await files_.remove_file(*temp_path));
                removed_temp = removed.has_value();
                output.failure.observe(removed);
            } catch (...) {
                output.failure.observe(std::current_exception());
            }
        }
        if (parent) {
            try {
                output.failure.observe(co_await parent->close());
            } catch (...) {
                output.failure.observe(std::current_exception());
            }
        }
        // A refusal for want of space at the temporary's making or in its
        // write, before it was written whole and with no rename attempted,
        // left nothing visible once the temporary is unlinked: no sync was
        // asked of it and the target was not touched, so there is nothing a
        // later sync could fail to make good. Any other failure once a
        // temporary may exist fences, since the target's state is no longer
        // known here.
        output.space_refused = started && !rename_attempted && removed_temp
                               && output.stage
                                    < local_publication_stage::written
                               && !output.failure.exception()
                               && output.failure.error()
                               && refuses_space(*output.failure.error());
        if (started && output.failure.failed() && !output.space_refused)
            fenced_ = true;
        co_await admission.drain_inline(
          admission.byte_quantum(), admission.item_quantum());
        // Failures retain their typed error/exception alongside confirmed
        // stages.
        co_return output;
    }
    Backend& files_;
    workload_budget& budget_;
    local_publication_target target_;
    local_publication_limits limits_;
    // See share_device_latch().
    device_latch_ptr latch_;
    std::optional<workload_reservation> prepared_;
    std::optional<typename Backend::directory_cursor_type> prepared_parent_;
    byte_count prepared_working_{};
    byte_count prepared_write_credit_{}, prepared_write_allocation_{};
    runtime::first_failure close_failure_;
    seastar::gate operations_;
    bool busy_{false}, closing_{false}, closed_{false}, fenced_{false};
    // The prepared grant was given, not reserved here.
    bool funded_{false};
};
} // namespace kwaque::storage
