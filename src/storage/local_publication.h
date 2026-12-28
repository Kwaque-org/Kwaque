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
// Attempts one publication of a generation tries, each under its own temporary;
// one an interrupted attempt left is passed over.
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
// The files a rename's two names lead to: no target while no file has that
// name.
struct rename_identities final {
    runtime::file_status source;
    std::optional<runtime::file_status> target;
};
// Nothing when no file has the source's name, or a name could not be read.
template<runtime::file_system_backend Backend>
seastar::future<std::optional<rename_identities>> read_rename_identities(
  Backend& files,
  const runtime::file_path& from,
  const runtime::file_path& to) {
    try {
        const auto source = co_await files.stat(from);
        if (!source) co_return std::nullopt;
        const auto target = co_await files.stat(to);
        if (target) co_return rename_identities{*source, *target};
        if (target.error().code() == errc::not_found)
            co_return rename_identities{*source, std::nullopt};
    } catch (...) {
        static_cast<void>(recognized_or_rethrown());
    }
    co_return std::nullopt;
}
// Whether a rename that replaces no file, refused with `why`, was refused for
// space or quota with nothing visible: its source, which its caller alone
// names, is still there, and its target is not. Read after the refusal and
// never inferred from it, so a rename that changed a name stays a failure that
// fences.
template<runtime::file_system_backend Backend>
seastar::future<bool> rename_unchanged(
  Backend& files,
  const runtime::operation_error& why,
  const runtime::file_path& from,
  const runtime::file_path& to) {
    if (!refuses_space(why)) co_return false;
    const auto after = co_await read_rename_identities(files, from, to);
    co_return after && !after->target;
}
// The same of a rename that may replace its target, held to what both names led
// to `before` it.
template<runtime::file_system_backend Backend>
seastar::future<bool> replacement_unchanged(
  Backend& files,
  const runtime::operation_error& why,
  const runtime::file_path& from,
  const runtime::file_path& to,
  const std::optional<rename_identities>& before) {
    if (!before || !refuses_space(why)) co_return false;
    const auto same = [](
                        const runtime::file_status& a,
                        const runtime::file_status& b) noexcept {
        return a.kind == b.kind && a.device == b.device && a.inode == b.inode;
    };
    const auto after = co_await read_rename_identities(files, from, to);
    if (!after || !same(after->source, before->source)) co_return false;
    if (!before->target || !after->target)
        co_return !before->target && !after->target;
    co_return same(*after->target, *before->target);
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
    bool admission_rejected{false};
    // Refused for want of space or quota before its temporary was written
    // whole, or at a rename that changed neither name, with the temporary
    // unlinked: nothing is visible, so the publisher is not fenced and the same
    // publication may be asked again.
    bool space_refused{false};
    // Publication may have created a temp that survives a crash, even when
    // exclusive open returned an error; only externally reconciled ownership
    // authorizes cleanup.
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

// The largest payload one publication writes whole.
inline constexpr byte_count publication_payload_bytes{64_KiB};
// Its frames and control, beside the payload, native write backing and the
// bounded path allocations charged below.
inline constexpr byte_count publication_execution_bytes{64_KiB};

// What a publisher's prepare() reserves for `working_bytes`.
[[nodiscard]] inline runtime::result<byte_count> local_publication_charge(
  const workload_budget& budget, byte_count working_bytes) {
    if (working_bytes < byte_count{64_KiB} || working_bytes > byte_count{4_MiB})
        return runtime::failure(detail::path_error(errc::invalid_argument));
    auto path = budget.allocation_charge(
      byte_count{runtime::maximum_file_path_bytes + 1});
    if (!path) return runtime::failure(path.error());
    // One physical write slot, on any device: its staging and, where what a
    // short write left is copied, that copy each use at most one maximum served
    // allocation.
    const byte_count write_credit{2 * maximum_contiguous_allocation_bytes};
    return byte_count{
      working_bytes.value() + publication_execution_bytes.value()
      + write_credit.value() + 8U * path->value()};
}
// What the outcome of one publication no prepare() funded keeps of `budget`,
// for a payload or a stream's working set charged at most `working_bytes`:
// the publication's reservation (its payload or working set, its execution
// allowance, its write backing and paths) with the publication's handles.
// Bounded as prepare() funds one, its write backing at most two of the
// largest allocations, and never below the 64 KiB it is funded with.
[[nodiscard]] inline runtime::result<workload_charge> local_publication_held(
  const workload_budget& budget, byte_count working_bytes) {
    const auto charge = local_publication_charge(
      budget, std::max(working_bytes, byte_count{64_KiB}));
    if (!charge) return runtime::failure(charge.error());
    return reservation_units(budget, *charge, publication_handles);
}
// What that publication holds of `budget` at once while it runs: its
// reservation, and a second one for the write backing past its credit.
[[nodiscard]] inline runtime::result<workload_charge>
local_publish_charge(const workload_budget& budget, byte_count working_bytes) {
    const auto held = local_publication_held(budget, working_bytes);
    if (!held) return runtime::failure(held.error());
    const auto staging = reservation_units(budget, byte_count{});
    if (!staging) return runtime::failure(staging.error());
    return *held + *staging;
}

// Appends to a file being published, from its first byte on, and never past the
// most it may have: what would is refused out_of_range with nothing written.
class local_publication_stream final {
public:
    local_publication_stream(runtime::file& file, byte_count most) noexcept
      : file_(file)
      , most_(most) {}
    local_publication_stream(const local_publication_stream&) = delete;
    local_publication_stream&
    operator=(const local_publication_stream&) = delete;
    [[nodiscard]] byte_count written() const noexcept { return written_; }
    // The first append that failed. The publication fails with it, whatever its
    // writer returns or throws.
    [[nodiscard]] const runtime::result<void>& failed() const noexcept {
        return failed_;
    }
    // An append that threw, or that its writer did not wait for.
    [[nodiscard]] bool unfinished() const noexcept { return appending_; }
    // At most 64 KiB. After a failure every later one is closed, and so is one
    // begun before the last ended, which fails the file. One that throws, its
    // own allocation's failure included, leaves the stream unfinished.
    [[nodiscard]] seastar::future<runtime::result<void>>
    append(bytes::fragmented_buffer page) {
        const auto closed = [] {
            return seastar::make_ready_future<runtime::result<void>>(
              runtime::failure(detail::path_error(errc::closed)));
        };
        if (!failed_) return closed();
        if (appending_) {
            failed_ = runtime::failure(detail::path_error(errc::closed));
            return closed();
        }
        appending_ = true;
        return finish(std::move(page));
    }
    // Ends once an append does that its writer left running. None is begun
    // after it.
    [[nodiscard]] seastar::future<> close() { return appends_.close(); }

private:
    seastar::future<runtime::result<void>>
    finish(bytes::fragmented_buffer page) {
        const auto holder = appends_.hold();
        auto done = co_await write(std::move(page));
        appending_ = false;
        if (failed_) failed_ = done;
        co_return done;
    }
    seastar::future<runtime::result<void>>
    write(bytes::fragmented_buffer page) {
        const auto size = page.size();
        if (size.value() == 0 || size.value() > 64_KiB)
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
        if (size.value() > most_.value() - written_.value())
            co_return runtime::failure(detail::path_error(errc::out_of_range));
        auto done = co_await file_.write(
          runtime::file_position{written_.value()}, std::move(page));
        if (!done) co_return runtime::failure(done.error());
        if (*done != size)
            co_return runtime::failure(detail::path_error(errc::io_failure));
        written_ = byte_count{written_.value() + size.value()};
        co_return runtime::result<void>{};
    }
    runtime::file& file_;
    byte_count most_;
    byte_count written_{};
    runtime::result<void> failed_{};
    bool appending_{false};
    seastar::gate appends_;
};
namespace detail {
template<typename Writer>
concept exact_publication_writer = requires(
  Writer& writer, runtime::file& file, codec::cooperative_work& work) {
    {
        writer(file, work)
    } -> std::same_as<seastar::future<runtime::result<void>>>;
};
template<typename Writer>
concept paged_publication_writer = requires(
  Writer& writer,
  local_publication_stream& stream,
  codec::cooperative_work& work) {
    {
        writer(stream, work)
    } -> std::same_as<seastar::future<runtime::result<void>>>;
};
} // namespace detail

// One externally owned namespace target. The caller holds its serialization
// from snapshot selection through publish completion, and the parent chain is
// already durable. Rejects overlap without queuing and fences after uncertain
// effects.
template<runtime::file_system_backend Backend>
class local_file_publisher final : public runtime::shard_affine {
public:
    local_file_publisher(
      Backend& files, workload_budget& budget, local_publication_target target)
      : files_(files)
      , budget_(budget)
      , target_(std::move(target)) {}
    local_file_publisher(const local_file_publisher&) = delete;
    local_file_publisher& operator=(const local_file_publisher&) = delete;
    ~local_file_publisher() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-PUBLICATION-DRAINED"},
          closed_,
          "publisher destroyed before joined close");
    }

    // The device's shared latch (device_latch): each write-side step of a
    // publication that fails the device is kept there; reads are not.
    void share_device_latch(device_latch_ptr latch) noexcept {
        assert_current();
        latch_ = std::move(latch);
    }

    // Reserve before accepting work that must later publish. Keeps the parent
    // directory open, so its sync after the rename needs no admission. A
    // returned outcome keeps the allowance occupied until released.
    [[nodiscard]] seastar::future<runtime::result<void>>
    prepare(byte_count working_bytes, codec::cooperative_work& admission) {
        assert_current();
        if (closing_ || closed_ || fenced_)
            co_return runtime::failure(detail::path_error(errc::closed));
        if (busy_ || prepared_)
            co_return runtime::failure(detail::path_error(errc::queue_full));
        auto charge = local_publication_charge(budget_, working_bytes);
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
    // The same, funded by `held`, an exclusive grant of at least
    // local_publication_charge(); release_prepared() gives it back unchanged
    // after close.
    [[nodiscard]] seastar::future<runtime::result<void>> prepare(
      workload_reservation held,
      byte_count working_bytes,
      codec::cooperative_work& admission) {
        assert_current();
        if (closing_ || closed_ || fenced_)
            co_return runtime::failure(detail::path_error(errc::closed));
        if (busy_ || prepared_)
            co_return runtime::failure(detail::path_error(errc::queue_full));
        auto charge = local_publication_charge(budget_, working_bytes);
        if (!charge) co_return runtime::failure(charge.error());
        if (
          !budget_.owns(held) || !held.exclusive()
          || held.retained_bytes() < *charge)
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
        co_return co_await prepare_funded(
          std::move(held), working_bytes, admission, true);
    }
    // Once closed, the grant a funded prepare() was given, for its funder; none
    // while an outcome still holds a share of it.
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
    // As above, but the rename first awaits `ready`, a dependency the record
    // must not be visible before; a failed dependency leaves the target
    // untouched.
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
          payload.empty() || payload.size() > publication_payload_bytes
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
                                   publication_execution_bytes.value()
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
    // Stream pages of at most 64 KiB per write into a new immutable file of
    // file_bytes; the writer stays alive through the joined call.
    //
    // A writer that takes a local_publication_stream does not know the length
    // beforehand: file_bytes is then the most the file may have, and what the
    // stream was given is what it must have exactly.
    template<typename Writer>
    requires(detail::exact_publication_writer<Writer>
             || detail::paged_publication_writer<Writer>)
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
                                   + publication_execution_bytes.value()
                                   + backing->value() + paths->value()});
        if (!reservation) return reject(reservation.error());
        if (!prepared_) {
            if (
              auto handles = reservation->try_acquire_handles(
                publication_handles);
              !handles)
                return reject(handles.error());
        }
        auto native = [&] {
            if constexpr (detail::exact_publication_writer<Writer>)
                return std::move(writer);
            else
                return paged_writer<Writer>{std::move(writer), file_bytes};
        }();
        return publish_owned(
          request,
          std::move(native),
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
          || (target_.policy != runtime::file_rename_policy::replace && target_.policy != runtime::file_rename_policy::no_replace))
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
    template<typename Writer>
    struct paged_writer final {
        Writer writer;
        byte_count most;
        seastar::future<runtime::result<byte_count>>
        operator()(runtime::file& file, codec::cooperative_work& work) {
            local_publication_stream stream{file, most};
            runtime::result<void> written;
            std::exception_ptr thrown;
            try {
                written = co_await writer(stream, work);
            } catch (...) {
                thrown = std::current_exception();
            }
            const bool unfinished = stream.unfinished();
            co_await stream.close();
            // What the device answered decides what becomes of its owners, so
            // the writer's own word for it never stands in its place.
            if (!stream.failed())
                co_return runtime::failure(stream.failed().error());
            if (thrown) std::rethrow_exception(thrown);
            if (unfinished)
                co_return runtime::failure(detail::path_error(errc::closed));
            if (!written) co_return runtime::failure(written.error());
            // Nobody asks for an empty file, and a reader would take one for a
            // torn one.
            if (stream.written().value() == 0)
                co_return runtime::failure(
                  detail::path_error(errc::invalid_argument));
            co_return stream.written();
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
        bool rename_unchanged = false;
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
                // Each write is at most 64 KiB; total file length is not one
                // write's staging size.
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
                    auto expected = size;
                    if constexpr (!detail::exact_publication_writer<Writer>)
                        expected = *written;
                    auto actual = co_await temporary->size();
                    if (!actual) {
                        output.failure.observe(actual);
                        break;
                    }
                    if (*actual != expected.value()) {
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
                // What a rename that may replace its target is held to when
                // it is refused for space.
                const bool replaces = target_.policy
                                      == runtime::file_rename_policy::replace;
                std::optional<detail::rename_identities> before;
                if (replaces)
                    before = co_await detail::read_rename_identities(
                      files_, *temp_path, final);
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
                    else if (
                      co_await (
                        replaces
                          ? detail::replacement_unchanged(
                              files_,
                              renamed.error(),
                              *temp_path,
                              final,
                              before)
                          : detail::rename_unchanged(
                              files_, renamed.error(), *temp_path, final))) {
                        // No room for the new entry, and neither name
                        // changed: nothing is visible once the temporary
                        // is unlinked.
                        output.disposition
                          = local_publication_disposition::untouched;
                        rename_unchanged = true;
                    }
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
        if (owned_temp && (!rename_attempted || rename_unchanged)) {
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
        // A refusal for want of space before the temporary was written whole,
        // with no rename attempted, or at a rename that changed neither name,
        // left nothing visible once the temporary is unlinked; any other
        // failure once a temporary may exist fences.
        output.space_refused
          = started && removed_temp
            && ((!rename_attempted && output.stage < local_publication_stage::written) || rename_unchanged)
            && !output.failure.exception() && output.failure.error()
            && refuses_space(*output.failure.error());
        if (output.space_refused) output.temporary_may_exist = false;
        if (started && output.failure.failed() && !output.space_refused)
            fenced_ = true;
        co_await admission.drain_inline(
          admission.byte_quantum(), admission.item_quantum());
        co_return output;
    }
    Backend& files_;
    workload_budget& budget_;
    local_publication_target target_;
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
