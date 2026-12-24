#pragma once

#include "src/base/units.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/util/defer.hh>

#include <memory>
#include <optional>
#include <type_traits>

namespace kwaque::storage {
template<runtime::file_system_backend Backend, local_directory_owner Owner>
class local_id_allocator;
template<runtime::file_system_backend Backend, typename Owner>
class wal_writer;
struct local_control_snapshot final {
    local_publication_generation generation;
    local_shard_control fields;
};
// Updates that may wait behind the one in flight: one for each other owner of
// the control, which are the WAL writer, the ID allocator and the checkpoint.
inline constexpr std::uint32_t maximum_control_waiters = 2;
namespace detail {
inline runtime::result<void> control_progress(
  const local_shard_control& before, const local_shard_control& after) {
    const auto wrong = [] {
        return runtime::failure(path_error(errc::wrong_context));
    };
    if (
      after.wal_high < before.wal_high || after.object_high < before.object_high
      || after.decision_high < before.decision_high
      || after.deletion_high < before.deletion_high)
        return wrong();
    if (before.wal_head) {
        if (!after.wal_head
            || after.wal_head->incarnation.canonical_less(before.wal_head->incarnation)
            || (after.wal_head->incarnation == before.wal_head->incarnation
                && after.wal_head->header_digest != before.wal_head->header_digest))
            return wrong();
    }
    if (after.wal_head) {
        auto high = local_wal_high::from_incarnation(
          after.wal_head->incarnation);
        if (!high || *high > after.wal_high) return wrong();
    }
    if (before.checkpoint && after.checkpoint != before.checkpoint) {
        if (
          !after.checkpoint
          || after.checkpoint->sequence() <= before.checkpoint->sequence())
            return wrong();
    }
    if (after.checkpoint && (!after.wal_head || after.checkpoint->kind()!=local_root_kind::checkpoint
        || after.checkpoint->position().value()!=0 || after.checkpoint->sequence().value()>after.object_high.value()))
        return wrong();
    return {};
}
struct unchanged_control_dependencies final {
    seastar::future<runtime::result<void>> operator()(
      const local_control_snapshot& before,
      const local_shard_control& after,
      codec::cooperative_work&) const {
        if (
          before.fields.wal_head != after.wal_head
          || before.fields.checkpoint != after.checkpoint)
            return seastar::make_ready_future<runtime::result<void>>(
              runtime::failure(path_error(errc::invalid_argument)));
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::result<void>{});
    }
};
} // namespace detail

// The file the control record pins that its open failed on, if it was one.
struct local_control_pin final {
    std::optional<model::wal_incarnation_id> wal_head;
    std::optional<local_object_sequence> checkpoint;
};
// One per mutable control target. The directory owner and workload outlive
// it and its outcomes; its owner joins close() after every owner that holds
// it, as the engine's stop does.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
class local_control_owner final : public runtime::shard_affine {
public:
    // What open() holds of `budget` while the owner lives: the reservation
    // for its own work.
    [[nodiscard]] static runtime::result<workload_charge>
    charge(const workload_budget& budget) {
        return reservation_units(budget, owner_bytes);
    }
    // The most open() holds of `budget` at once under `limits`: its own
    // reservation, its record, and beside them one more read at a time (the
    // store's identity before the record, the WAL head, the checkpoint's
    // root) or the record's confirmation.
    [[nodiscard]] static runtime::result<workload_charge> opening_charge(
      const workload_budget& budget, const local_store_io_limits& limits) {
        const auto held = charge(budget);
        const auto read = local_metadata_read_charge(budget, limits);
        const auto confirmed = detail::confirm_local_metadata_charge(
          budget, limits);
        if (!held) return runtime::failure(held.error());
        if (!read) return runtime::failure(read.error());
        if (!confirmed) return runtime::failure(confirmed.error());
        return *held + *read + either({*read, *confirmed});
    }
    // The most one update holds of `budget` at once under `limits`: its own
    // reservation, beside the new WAL head's or checkpoint root's read, or
    // beside the record's publication (encoded within the operation bytes).
    // A waiter holds its own reservation only; the outcome returned keeps
    // one of the two (kept_charge()).
    [[nodiscard]] static runtime::result<workload_charge> update_charge(
      const workload_budget& budget, const local_store_io_limits& limits) {
        const auto held = reservation_units(budget, update_bytes(limits));
        const auto read = local_metadata_read_charge(budget, limits);
        const auto published = local_publish_charge(
          budget, limits.operation_bytes);
        if (!held) return runtime::failure(held.error());
        if (!read) return runtime::failure(read.error());
        if (!published) return runtime::failure(published.error());
        return *held + either({*read, *published});
    }
    // What an update's outcome keeps of `budget` for its caller until it is
    // dropped: the update's own reservation, or the publication's.
    [[nodiscard]] static runtime::result<workload_charge> kept_charge(
      const workload_budget& budget, const local_store_io_limits& limits) {
        const auto held = reservation_units(budget, update_bytes(limits));
        const auto published = local_publication_held(
          budget, limits.operation_bytes);
        if (!held) return runtime::failure(held.error());
        if (!published) return runtime::failure(published.error());
        return either({*held, *published});
    }
    [[nodiscard]] static seastar::future<
      runtime::result<std::unique_ptr<local_control_owner>>>
    open(
      Backend& files,
      Owner& owner,
      local_device_spec spec,
      std::uint32_t shard,
      bool require_head,
      workload_budget& budget,
      local_store_io_limits limits,
      codec::cooperative_work& work,
      local_control_pin* reading = nullptr) {
        if (auto valid = validate_local_device_spec(spec); !valid)
            co_return runtime::failure(valid.error());
        if (auto valid = limits.validate(); !valid)
            co_return runtime::failure(valid.error());
        if (!spec.controls() || shard >= spec.identity.shard_count)
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
        auto held = budget.try_reserve(owner_bytes);
        if (!held) co_return runtime::failure(held.error());
        auto ownership = co_await owner.validate(spec);
        if (!ownership) co_return runtime::failure(ownership.error());
        auto paths = local_paths::make(spec.root).value();
        const auto marker = paths.store();
        const auto path = paths.control(shard);
        if (!marker) co_return runtime::failure(marker.error());
        if (!path) co_return runtime::failure(path.error());
        {
            auto identity = co_await load_local_identity(
              files, spec, *marker, budget, limits, work);
            if (!identity) co_return runtime::failure(identity.error());
            if (
              std::get<local_store_identity>(identity->value.payload())
              != spec.identity)
                co_return runtime::failure(
                  detail::path_error(errc::wrong_context));
        }
        auto loaded = co_await load_local_control(
          files, spec, shard, *path, budget, limits, work);
        if (!loaded) co_return runtime::failure(loaded.error());
        const auto fields = std::get<local_shard_control>(
          loaded->value.payload());
        if (
          (!fields.wal_head && require_head)
          || (!fields.wal_head && fields.checkpoint))
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        if (fields.wal_head) {
            auto head = co_await load_local_wal_head(
              files, spec, shard, *fields.wal_head, budget, limits, work);
            if (!head) {
                if (reading) reading->wal_head = fields.wal_head->incarnation;
                co_return runtime::failure(head.error());
            }
        }
        std::optional<local_wal_cursor> checkpoint_end;
        if (fields.checkpoint) {
            auto root = co_await load_local_checkpoint_root(
              files, spec, shard, *fields.checkpoint, budget, limits, work);
            if (!root) {
                if (reading)
                    reading->checkpoint = fields.checkpoint->sequence();
                co_return runtime::failure(root.error());
            }
            checkpoint_end
              = std::get<local_checkpoint_root>(root->value.payload()).end;
        }
        // Generation and counters are preserved; no append or checkpoint
        // authority.
        auto confirmed = co_await detail::confirm_local_metadata(
          files,
          spec,
          *path,
          loaded->value.encoded_bytes(),
          budget,
          limits,
          work);
        if (confirmed.failure.failed()) {
            auto failure = confirmed.failure.outcome();
            co_return runtime::failure(failure.error());
        }
        auto parent = local_parent_path(*path);
        co_return std::unique_ptr<local_control_owner>{new local_control_owner(
          files,
          owner,
          std::move(spec),
          shard,
          budget,
          limits,
          {loaded->value.header().generation(), fields},
          checkpoint_end,
          std::move(*held),
          std::move(parent))};
    }
    local_control_owner(const local_control_owner&) = delete;
    local_control_owner& operator=(const local_control_owner&) = delete;
    ~local_control_owner() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-CONTROL-DRAINED"},
          closed_ && !id_allocator_active_ && !wal_writer_active_,
          "control owner destroyed before joined close and allocator release");
    }
    [[nodiscard]] runtime::result<local_control_snapshot> snapshot() const {
        assert_current();
        if (closing_ || closed_ || fenced_)
            return runtime::failure(detail::path_error(errc::closed));
        return current_;
    }
    // Where the durable checkpoint ends; absent before the first.
    [[nodiscard]] std::optional<local_wal_cursor>
    checkpoint_end() const noexcept {
        assert_current();
        return checkpoint_end_;
    }
    // The edit is synchronous, on a candidate copy. Updates take turns in call
    // order, each edit against the fields current at its turn; a waiter beyond
    // maximum_control_waiters is rejected, and waiters are rejected at close.
    template<typename Edit>
    requires std::same_as<
               std::invoke_result_t<Edit&, local_shard_control&>,
               runtime::result<void>>
             && std::is_nothrow_move_constructible_v<Edit>
    [[nodiscard]] seastar::future<local_publication_outcome>
    update(Edit edit, codec::cooperative_work& work) {
        return update(
          std::move(edit), detail::unchanged_control_dependencies{}, work);
    }
    // New head/checkpoint references need a readiness validator, whose capture
    // pins dependencies through publication. A new checkpoint's root begins
    // where the durable one ended.
    template<typename Edit, typename Dependencies>
    requires std::same_as<
               std::invoke_result_t<Edit&, local_shard_control&>,
               runtime::result<void>>
             && std::same_as<
               std::invoke_result_t<
                 Dependencies&,
                 const local_control_snapshot&,
                 const local_shard_control&,
                 codec::cooperative_work&>,
               seastar::future<runtime::result<void>>>
             && std::is_nothrow_move_constructible_v<Edit>
             && std::is_nothrow_move_constructible_v<Dependencies>
    [[nodiscard]] seastar::future<local_publication_outcome> update(
      Edit edit, Dependencies dependencies, codec::cooperative_work& work) {
        static_assert(sizeof(Edit) + sizeof(Dependencies) <= 8_KiB);
        assert_current();
        auto reject = [](runtime::operation_error error) {
            local_publication_outcome result;
            result.failure.observe(error);
            result.admission_rejected = detail::publication_admission_pressure(
              error);
            return seastar::make_ready_future<local_publication_outcome>(
              std::move(result));
        };
        if (closing_ || closed_ || fenced_)
            return reject(detail::path_error(errc::closed));
        // A free turn is taken now; it never passes an update already waiting.
        auto turn = seastar::try_get_units(turn_, 1);
        if (!turn && waiting_ == maximum_control_waiters)
            return reject(
              runtime::make_file_error(
                errc::queue_full,
                runtime::file_failure_detail::admission_not_dispatched));
        auto reservation = budget_.try_reserve(update_bytes(limits_));
        if (!reservation) return reject(reservation.error());
        if (turn)
            return update_owned(
              std::move(edit),
              std::move(dependencies),
              work,
              std::move(*reservation),
              operations_.hold(),
              std::move(*turn));
        ++waiting_;
        return update_queued(
          std::move(edit),
          std::move(dependencies),
          work,
          std::move(*reservation),
          operations_.hold());
    }
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        assert_current();
        if (closed_) co_return runtime::result<void>{};
        if (wal_writer_active_)
            co_return runtime::failure(detail::path_error(errc::queue_full));
        if (closing_)
            co_return runtime::failure(
              runtime::make_file_error(
                errc::queue_full,
                runtime::file_failure_detail::admission_not_dispatched));
        closing_ = true;
        co_await operations_.close();
        auto result = co_await publisher_.close();
        closed_ = true;
        co_return result;
    }
    [[nodiscard]] bool fenced() const noexcept {
        assert_current();
        return fenced_;
    }
    // Shares the record's device latch: a device failure is kept there, and
    // every later update is refused with it before anything is touched.
    void share_device_latch(device_latch_ptr latch) noexcept {
        assert_current();
        publisher_.share_device_latch(latch);
        latch_ = std::move(latch);
    }
    // The reserve's bytes while one is held (control_reserve_bytes).
    [[nodiscard]] std::optional<byte_count> reserve() const noexcept {
        assert_current();
        return reserve_;
    }
    // Gives the reserve up for a publication refused for space with nothing
    // visible: unlinked and its directory synced. True when its bytes were
    // given back, here or by a joined release; the WAL makes it again at the
    // first sample with room (wal_writer::remake_held()) or the next start.
    [[nodiscard]] seastar::future<bool> release_reserve() {
        assert_current();
        if (releasing_) co_return co_await releasing_->get_shared_future();
        if (!reserve_ || closing_ || closed_) co_return false;
        const auto holder = operations_.hold();
        // Made before the reserve is let go: a release that cannot be
        // joined leaves the reserve held.
        releasing_.emplace();
        reserve_.reset();
        bool released = false;
        const auto told = seastar::defer([this, &released] noexcept {
            auto ended = std::move(*releasing_);
            releasing_.reset();
            ended.set_value(released);
        });
        try {
            auto path = reserve_path();
            const bool gone
              = path
                && latched(latch_, co_await detail::unlink_file(files_, *path));
            if (gone) {
                // A file system that frees an unlinked file's blocks once
                // its removal is committed gives them back here.
                auto parent = co_await files_.open_directory(
                  local_parent_path(*path));
                if (parent) {
                    runtime::first_failure failed;
                    try {
                        failed.observe(
                          latched(latch_, co_await parent->sync()));
                    } catch (...) {
                        failed.observe(std::current_exception());
                    }
                    // Closed whatever the sync did.
                    try {
                        static_cast<void>(co_await parent->close());
                    } catch (...) {
                        failed.observe(std::current_exception());
                    }
                    if (failed.exception())
                        std::rethrow_exception(failed.exception());
                    released = !failed.failed();
                }
            }
        } catch (...) {
            static_cast<void>(detail::recognized_or_rethrown());
        }
        co_return released;
    }
    // Whether a publication refused for space with nothing visible is tried
    // once more: the reserve was given up and no device failure was kept since.
    [[nodiscard]] seastar::future<bool>
    space_given(bool space_refused, const device_latch_ptr& latch) {
        assert_current();
        if (!space_refused || !co_await release_reserve()) co_return false;
        co_return latch_proof(latch).has_value();
    }
    [[nodiscard]] std::uint32_t waiting() const noexcept {
        assert_current();
        return waiting_;
    }
    [[nodiscard]] const workload_budget& budget() const noexcept {
        assert_current();
        return budget_;
    }

private:
    static constexpr byte_count owner_bytes{32_KiB};
    // What an update reserves for its own work while it waits and runs.
    [[nodiscard]] static byte_count
    update_bytes(const local_store_io_limits& limits) noexcept {
        return byte_count{
          limits.operation_bytes.value() + limits.execution_bytes.value()};
    }
    friend class local_id_allocator<Backend, Owner>;
    friend class wal_writer<Backend, Owner>;
    // Where the reserve is: beside this record, in the shard's directory.
    [[nodiscard]] runtime::result<runtime::file_path> reserve_path() const {
        auto paths = local_paths::make(spec_.root);
        if (!paths) return runtime::failure(paths.error());
        return paths->reserve(shard_);
    }
    local_control_owner(
      Backend& files,
      Owner& owner,
      local_device_spec spec,
      std::uint32_t shard,
      workload_budget& budget,
      local_store_io_limits limits,
      local_control_snapshot current,
      std::optional<local_wal_cursor> checkpoint_end,
      workload_reservation held,
      runtime::file_path parent)
      : state_reservation_(std::move(held))
      , files_(files)
      , owner_(owner)
      , spec_(std::move(spec))
      , shard_(shard)
      , budget_(budget)
      , limits_(limits)
      , current_(current)
      , checkpoint_end_(checkpoint_end)
      , publisher_(
          files,
          budget,
          {spec_.shard_owner(shard).value(),
           spec_.root,
           std::move(parent),
           runtime::file_name::make("control").value(),
           runtime::file_rename_policy::replace,
           current.generation}) {}
    template<typename Edit, typename Dependencies>
    seastar::future<local_publication_outcome> update_queued(
      Edit edit,
      Dependencies dependencies,
      codec::cooperative_work& work,
      workload_reservation reservation,
      seastar::gate::holder holder) {
        std::optional<seastar::semaphore_units<>> turn;
        {
            auto waited = seastar::defer([this] noexcept { --waiting_; });
            turn.emplace(co_await seastar::get_units(turn_, 1));
        }
        if (closing_ || closed_ || fenced_) {
            local_publication_outcome output{std::move(reservation)};
            output.failure.observe(detail::path_error(errc::closed));
            co_return output;
        }
        co_return co_await update_owned(
          std::move(edit),
          std::move(dependencies),
          work,
          std::move(reservation),
          std::move(holder),
          std::move(*turn));
    }
    template<typename Edit, typename Dependencies>
    seastar::future<local_publication_outcome> update_owned(
      Edit edit,
      Dependencies dependencies,
      codec::cooperative_work& work,
      workload_reservation reservation,
      seastar::gate::holder holder,
      seastar::semaphore_units<> turn) {
        busy_ = true;
        auto idle = seastar::defer([this] noexcept { busy_ = false; });
        static_cast<void>(holder);
        static_cast<void>(turn);
        local_publication_outcome output{std::move(reservation)};
        std::optional<local_wal_cursor> checkpoint_end;
        try {
            do {
                auto generation = current_.generation.checked_successor();
                if (!generation) {
                    output.failure.observe(
                      detail::path_error(errc::out_of_range));
                    break;
                }
                auto checked = co_await owner_.validate(spec_);
                if (!checked) {
                    output.failure.observe(checked);
                    break;
                }
                auto candidate = current_.fields;
                checked = edit(candidate);
                if (!checked) {
                    output.failure.observe(checked);
                    break;
                }
                checked = detail::control_progress(current_.fields, candidate);
                if (!checked) {
                    output.failure.observe(checked);
                    break;
                }
                checked = co_await dependencies(current_, candidate, work);
                if (!checked) {
                    output.failure.observe(checked);
                    break;
                }
                if (
                  candidate.wal_head != current_.fields.wal_head
                  && candidate.wal_head) {
                    auto head = co_await load_local_wal_head(
                      files_,
                      spec_,
                      shard_,
                      *candidate.wal_head,
                      budget_,
                      limits_,
                      work);
                    if (!head) {
                        output.failure.observe(head);
                        break;
                    }
                }
                if (
                  candidate.checkpoint != current_.fields.checkpoint
                  && candidate.checkpoint) {
                    auto root = co_await load_local_checkpoint_root(
                      files_,
                      spec_,
                      shard_,
                      *candidate.checkpoint,
                      budget_,
                      limits_,
                      work);
                    if (!root) {
                        output.failure.observe(root);
                        break;
                    }
                    const auto& next = std::get<local_checkpoint_root>(
                      root->value.payload());
                    if (checkpoint_end_ && next.begin != *checkpoint_end_) {
                        output.failure.observe(
                          detail::path_error(errc::wrong_context));
                        break;
                    }
                    checkpoint_end = next.end;
                }
                const auto header = local_metadata_header::make(
                                      local_metadata_kind::shard_control,
                                      spec_.shard_owner(shard_).value(),
                                      *generation)
                                      .value();
                const local_metadata_payload payload{candidate};
                auto encoded = co_await encode_local_metadata(
                  {header, spec_.identity.metadata_alignment},
                  payload,
                  work,
                  limits_.operation_bytes,
                  limits_.charge);
                if (!encoded) {
                    output.failure.observe(
                      detail::path_error(encoded.error().code()));
                    break;
                }
                checked = co_await owner_.validate(spec_);
                if (!checked) {
                    output.failure.observe(checked);
                    break;
                }
                // The device's failure kept since is this update's, and
                // nothing is touched (share_device_latch()).
                if (auto proved = latch_proof(latch_); !proved) {
                    output.failure.observe(proved.error());
                    break;
                }
                output = co_await publisher_.publish(
                  {header.owner(), *generation, current_.generation},
                  std::move(encoded->bytes),
                  work);
                // Refused for space with nothing visible: encoded again and
                // tried once more once the reserve was given up. Such a refusal
                // does not fence the publisher.
                if (co_await space_given(output.space_refused, latch_)) {
                    auto again = co_await encode_local_metadata(
                      {header, spec_.identity.metadata_alignment},
                      payload,
                      work,
                      limits_.operation_bytes,
                      limits_.charge);
                    if (again) {
                        output = local_publication_outcome{};
                        output = co_await publisher_.publish(
                          {header.owner(), *generation, current_.generation},
                          std::move(again->bytes),
                          work);
                    }
                }
                if (
                  output.disposition
                  == local_publication_disposition::durable) {
                    current_ = {*generation, std::move(candidate)};
                    if (checkpoint_end) checkpoint_end_ = checkpoint_end;
                }
                if (
                  publisher_.fenced()
                  || output.disposition
                       == local_publication_disposition::uncertain)
                    fenced_ = true;
            } while (false);
        } catch (...) {
            output.failure.observe(std::current_exception());
            if (publisher_.fenced()) fenced_ = true;
        }
        co_return output;
    }
    // Declared first: release accounting after retained paths/state are freed.
    workload_reservation state_reservation_;
    Backend& files_;
    Owner& owner_;
    local_device_spec spec_;
    std::uint32_t shard_;
    workload_budget& budget_;
    local_store_io_limits limits_;
    local_control_snapshot current_;
    std::optional<local_wal_cursor> checkpoint_end_;
    local_file_publisher<Backend> publisher_;
    device_latch_ptr latch_;
    // Bytes held, set by the WAL writer at a start; the release in flight.
    std::optional<byte_count> reserve_;
    std::optional<seastar::shared_promise<bool>> releasing_;
    seastar::gate operations_;
    // One update at a time, in call order.
    seastar::semaphore turn_{1};
    std::uint32_t waiting_{0};
    bool id_allocator_active_{false};
    bool wal_writer_active_{false};
    bool busy_{false}, closing_{false}, closed_{false}, fenced_{false};
};
} // namespace kwaque::storage
