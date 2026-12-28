#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/runtime/file_error.h"
#include "src/storage/fragment_table.h"
#include "src/storage/local_metadata_file.h"
#include "src/storage/local_store_config.h"
#include "src/storage/workload_budget.h"

#include <algorithm>
#include <array>
#include <bitset>
#include <optional>
#include <string_view>

namespace kwaque::storage {

// What an interrupted publication left: the temporary of a file it was
// publishing, named for that file, its generation and its attempt.
enum class local_temporary_place : std::uint8_t {
    store,
    control,
    descriptor,
    data,
    published,
    object,
    checkpoint,
    evidence,
    decision,
    deletion
};
// One such temporary, by what names it again.
struct local_temporary final {
    std::uint32_t shard{0};
    std::uint8_t device{0};
    local_temporary_place place{local_temporary_place::store};
    std::uint8_t attempt{0};
    local_segment_name segment{};
    std::uint64_t sequence{0};
    local_publication_generation generation{};
};
static_assert(sizeof(local_temporary) == 48);
// The temporaries one start keeps to remove. Any beyond are counted, left,
// and removed by the next start.
inline constexpr std::uint32_t maximum_start_temporaries = 256;
// Where an inspection keeps the temporaries it accepts. WAL temporaries are not
// kept: the WAL's reclaimer takes each in at a restart.
struct local_temporary_sink final {
    fragment_table<local_temporary>* kept{nullptr};
    std::uint8_t device{0};
    // Those there was no room to keep.
    std::uint32_t beyond{0};
};
[[nodiscard]] inline runtime::result<runtime::file_path>
local_temporary_path(const local_paths& paths, const local_temporary& kept) {
    runtime::result<runtime::file_path> target = runtime::failure(
      detail::path_error(errc::invalid_argument));
    switch (kept.place) {
    case local_temporary_place::store:
        target = paths.store();
        break;
    case local_temporary_place::control:
        target = paths.control(kept.shard);
        break;
    case local_temporary_place::descriptor:
        target = paths.segment_file(
          kept.shard, kept.segment, local_segment_file::descriptor);
        break;
    case local_temporary_place::data:
        target = paths.segment_file(
          kept.shard, kept.segment, local_segment_file::data);
        break;
    case local_temporary_place::published:
        target = paths.segment_file(
          kept.shard, kept.segment, local_segment_file::published);
        break;
    case local_temporary_place::object: {
        auto sequence = local_object_sequence::make(kept.sequence);
        if (!sequence)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        target = paths.object(kept.shard, kept.segment, *sequence);
        break;
    }
    case local_temporary_place::checkpoint:
        target = paths.sequence_file(
          kept.shard, local_sequence_file::checkpoint, kept.sequence);
        break;
    case local_temporary_place::evidence:
        target = paths.sequence_file(
          kept.shard, local_sequence_file::evidence, kept.sequence);
        break;
    case local_temporary_place::decision:
        target = paths.sequence_file(
          kept.shard, local_sequence_file::decision, kept.sequence);
        break;
    case local_temporary_place::deletion:
        target = paths.sequence_file(
          kept.shard, local_sequence_file::deletion, kept.sequence);
        break;
    }
    if (!target) return runtime::failure(target.error());
    const auto split = target->value().rfind('/');
    auto leaf = runtime::file_name::make(target->value().substr(split + 1));
    if (!leaf) return runtime::failure(leaf.error());
    auto parent = runtime::file_path::make(
      split == 0 ? "/" : target->value().substr(0, split));
    if (!parent) return runtime::failure(parent.error());
    auto name = local_temporary_name(*leaf, kept.generation, kept.attempt);
    if (!name) return runtime::failure(name.error());
    return local_child_path(*parent, *name);
}

// What one walk of a store reserves, its root's or one shard's directory's: its
// execution reserve and the directory pages of the levels it holds open;
// beside it, at most two metadata reads at once (a shard's control and its WAL
// head or its checkpoint).
[[nodiscard]] inline byte_count
local_inspection_bytes(const local_store_io_limits& limits) noexcept {
    return byte_count{limits.execution_bytes.value() + 128_KiB};
}
// The directory levels a walk holds open at once, each a handle of its
// reservation.
inline constexpr std::uint32_t local_inspection_levels = 8;
// The most one walk holds of `budget` at once.
[[nodiscard]] inline runtime::result<workload_charge> local_inspection_charge(
  const workload_budget& budget, const local_store_io_limits& limits) {
    const auto walk = reservation_units(
      budget, local_inspection_bytes(limits), local_inspection_levels);
    const auto read = local_metadata_read_charge(budget, limits);
    if (!walk) return runtime::failure(walk.error());
    if (!read) return runtime::failure(read.error());
    return *walk + 2 * *read;
}

// What the walk of a device's root found: its identity, its own entries and
// how many shards shards/ lists. No shard's directory is entered: each is a
// walk of its own (local_shard_found).
struct local_root_found final {
    bool identity_present{false};
    // An entry of the store's own at the root, the identity's among them.
    bool storage_entries{false};
    bool mount_marker_seen{false};
    std::uint32_t shards{0};
    // The first entry found missing; the first failure and the file or
    // directory being read when it came.
    std::optional<runtime::file_path> missing;
    std::optional<runtime::operation_error> failure;
    std::optional<runtime::file_path> place;
};
// What the walk of one shard's directory on a device found, or the walks of
// several shards folded in shard order.
struct local_shard_found final {
    // The shards whose directory was asked for and those found and walked;
    // and the control records found among them.
    std::uint32_t asked{0};
    std::uint32_t walked{0};
    std::uint32_t controls{0};
    std::uint32_t headless_controls{0};
    byte_count headless_held{};
    std::uint32_t interrupted_creations{0};
    std::uint32_t deleting_segments{0};
    bool has_payload{false};
    bool zero_prefix{true};
    std::optional<runtime::file_path> missing;
    std::optional<runtime::operation_error> failure;
    std::optional<runtime::file_path> place;

    // Folds in the walk of a later shard. Nothing is folded after a failure,
    // as one walk of the shards in their order would have stopped there.
    void fold(local_shard_found later) {
        if (failure) return;
        asked += later.asked;
        walked += later.walked;
        controls += later.controls;
        headless_controls += later.headless_controls;
        headless_held = headless_held.checked_add(later.headless_held)
                          .value_or(headless_held);
        interrupted_creations += later.interrupted_creations;
        deleting_segments += later.deleting_segments;
        has_payload = has_payload || later.has_payload;
        zero_prefix = zero_prefix && later.zero_prefix;
        if (!missing) missing = std::move(later.missing);
        failure = later.failure;
        place = std::move(later.place);
    }
};

namespace detail {
inline bool initial_control(const local_loaded_metadata& record) {
    const auto& value = std::get<local_shard_control>(record.value.payload());
    return record.value.header().generation().value() == 1
           && value.wal_high.empty() && value.object_high.value() == 0
           && value.decision_high.value() == 0
           && value.deletion_high.value() == 0 && !value.checkpoint
           && !value.wal_head;
}
// Classifies `report` by a failure that says what the store holds
// (recovery_failure_verdict()); false for one that says nothing of it.
inline bool classify_store_error(
  local_store_report& report, runtime::operation_error error) {
    switch (recovery_failure_verdict(error.code())
              .value_or(recovery_store_verdict::unavailable)) {
    case recovery_store_verdict::unsupported:
        report.state = local_store_state::unsupported;
        break;
    case recovery_store_verdict::corrupt:
        report.state = local_store_state::corrupt;
        break;
    case recovery_store_verdict::lost:
        report.state = local_store_state::incomplete;
        break;
    case recovery_store_verdict::ready:
    case recovery_store_verdict::incomplete:
    case recovery_store_verdict::unavailable:
        return false;
    }
    report.reason = std::move(error);
    report.bootstrap_compatible = false;
    return true;
}

// One walk of a store: of its root (root()) or of one shard's directory
// (shard()), entry by entry, each directory at most once.
template<runtime::file_system_backend Backend>
class local_namespace_scan final {
    enum class node : std::uint8_t {
        root,
        shards,
        shard,
        wal,
        wal_bucket,
        segments,
        segment_bucket,
        segment,
        objects,
        checkpoints,
        evidence,
        decisions,
        deletions,
        wal_spares,
        segment_spares
    };
    struct frame final {
        std::optional<runtime::file_path> path;
        std::optional<typename Backend::directory_cursor_type> cursor;
        std::optional<runtime::directory_page> page;
        std::size_t index{0};
        bool end{false};
        node kind{node::root};
        std::uint32_t shard{0};
        std::uint8_t bucket{0};
        std::optional<local_segment_name> segment;
        std::uint16_t seen{0};
        std::optional<local_wal_head> head;
        local_wal_high wal_high;
        // The WAL file the shard's durable checkpoint ends in: names below
        // it are no longer part of the chain.
        std::optional<model::wal_incarnation_id> wal_floor;
    };

public:
    local_namespace_scan(
      Backend& files,
      const local_device_spec& spec,
      workload_budget& budget,
      local_store_io_limits limits,
      codec::cooperative_work& work,
      local_temporary_sink* temporaries)
      : files_(files)
      , spec_(spec)
      , budget_(budget)
      , limits_(limits)
      , work_(work)
      , paths_(local_paths::make(spec.root).value())
      , temporaries_(temporaries) {}

    // Walks the root: the identity, the root's entries and the names under
    // shards/, into `into`. Rethrows an exception once every directory it
    // opened is closed.
    seastar::future<> root(local_root_found& into) {
        root_ = &into;
        runtime::first_failure failed;
        auto reservation = budget_.try_reserve(local_inspection_bytes(limits_));
        if (!reservation) {
            into.failure = reservation.error();
            co_return;
        }
        if (
          auto held = reservation->try_acquire_handles(
            static_cast<std::uint32_t>(frames_.size()));
          !held) {
            into.failure = held.error();
            co_return;
        }
        try {
            do {
                auto marker_path = paths_.store();
                if (!marker_path) {
                    failed.observe(marker_path);
                    break;
                }
                reading_ = *marker_path;
                {
                    auto marker = co_await load_local_identity(
                      files_, spec_, *marker_path, budget_, limits_, work_);
                    if (!marker) {
                        if (marker.error().code() != errc::not_found) {
                            failed.observe(marker);
                            break;
                        }
                    } else {
                        into.identity_present = true;
                        if (
                          std::get<local_store_identity>(
                            marker->value.payload())
                          != spec_.identity) {
                            failed.observe(path_error(errc::wrong_context));
                            break;
                        }
                    }
                }
                reading_ = spec_.root;
                auto started = co_await push(spec_.root, node::root, nullptr);
                if (!started) {
                    failed.observe(started);
                    break;
                }
                co_await walk(failed);
            } while (false);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_await close(failed);
        if (failed.exception()) std::rethrow_exception(failed.exception());
        if (failed.failed()) {
            into.failure = *failed.error();
            into.place = std::move(reading_);
        }
        into.missing = std::move(missing_);
    }

    // Walks shards/`shard` into `into`; a directory that is not there is
    // asked for and not walked, which the root's listing judges. Rethrows an
    // exception once every directory it opened is closed.
    seastar::future<> shard(std::uint32_t shard, local_shard_found& into) {
        found_ = &into;
        ++into.asked;
        runtime::first_failure failed;
        auto reservation = budget_.try_reserve(local_inspection_bytes(limits_));
        if (!reservation) {
            into.failure = reservation.error();
            co_return;
        }
        if (
          auto held = reservation->try_acquire_handles(
            static_cast<std::uint32_t>(frames_.size()));
          !held) {
            into.failure = held.error();
            co_return;
        }
        try {
            do {
                auto control = paths_.control(shard);
                if (!control) {
                    failed.observe(control);
                    break;
                }
                reading_ = local_parent_path(*control);
                auto started = co_await push(
                  *reading_, node::shard, nullptr, shard);
                if (!started && started.error().code() == errc::not_found) {
                    reading_.reset();
                    break;
                }
                ++into.walked;
                if (!started) {
                    failed.observe(started);
                    break;
                }
                co_await walk(failed);
            } while (false);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_await close(failed);
        if (failed.exception()) std::rethrow_exception(failed.exception());
        if (failed.failed()) {
            into.failure = *failed.error();
            into.place = std::move(reading_);
        }
        into.missing = std::move(missing_);
    }

private:
    // Walks from the directory pushed last until every directory under it is
    // done or the first failure, kept in `failed`.
    seastar::future<> walk(runtime::first_failure& failed) {
        while (depth_ && !failed.failed()) {
            auto& current = frames_[depth_ - 1];
            if (
              !current.page
              || current.index == current.page->entries().size()) {
                current.page.reset();
                current.index = 0;
                if (current.end) {
                    finish(current);
                    auto closed = co_await current.cursor->close();
                    if (!closed) {
                        failed.observe(closed);
                        break;
                    }
                    current.cursor.reset();
                    current.path.reset();
                    --depth_;
                    continue;
                }
                auto ready = co_await path_checkpoint(work_);
                if (!ready) {
                    failed.observe(ready);
                    break;
                }
                auto page = co_await current.cursor->next(
                  {.maximum_entries = item_count{16},
                   .maximum_name_bytes = byte_count{4_KiB}});
                if (!page) {
                    reading_ = current.path;
                    failed.observe(page);
                    break;
                }
                current.end = page->end();
                current.page.emplace(std::move(*page));
                continue;
            }
            auto ready = co_await path_checkpoint(work_);
            if (!ready) {
                failed.observe(ready);
                break;
            }
            const auto& entry = current.page->entries()[current.index++];
            auto checked = co_await entry_at(current, entry);
            if (!checked) {
                // A record its shard's directory named, or else the entry
                // itself.
                if (!reading_)
                    if (auto at = local_child_path(*current.path, entry.name))
                        reading_ = std::move(*at);
                failed.observe(checked);
                break;
            }
        }
    }
    // Closes every directory the walk still holds, keeping what fails.
    seastar::future<> close(runtime::first_failure& failed) {
        while (depth_) {
            auto& frame = frames_[depth_ - 1];
            frame.page.reset();
            if (frame.cursor) {
                try {
                    failed.observe(co_await frame.cursor->close());
                } catch (...) {
                    failed.observe(std::current_exception());
                }
                frame.cursor.reset();
            }
            frame.path.reset();
            --depth_;
        }
    }
    seastar::future<runtime::result<void>> push(
      runtime::file_path path,
      node kind,
      const frame* parent,
      std::optional<std::uint32_t> shard = {},
      std::optional<std::uint8_t> bucket = {},
      std::optional<local_segment_name> segment = {}) {
        if (depth_ == frames_.size())
            co_return runtime::failure(path_error(errc::resource_exhausted));
        auto checked = co_await inspect_local_path(
          files_, spec_.root, path, runtime::file_kind::directory, work_);
        if (!checked) co_return checked;
        auto opened = co_await files_.open_directory(path);
        if (!opened) co_return runtime::failure(opened.error());
        auto& next = frames_[depth_++];
        next.path = std::move(path);
        next.cursor.emplace(std::move(*opened));
        next.page.reset();
        next.index = 0;
        next.end = false;
        next.kind = kind;
        next.seen = 0;
        next.shard = shard.value_or(parent ? parent->shard : 0);
        next.bucket = bucket.value_or(parent ? parent->bucket : 0);
        next.segment = segment  ? segment
                       : parent ? parent->segment
                                : std::nullopt;
        next.head = parent ? parent->head : std::nullopt;
        next.wal_high = parent ? parent->wal_high : local_wal_high{};
        next.wal_floor = parent ? parent->wal_floor : std::nullopt;
        if (kind == node::shard && spec_.controls()) {
            auto control_path = paths_.control(next.shard);
            if (!control_path) co_return runtime::failure(control_path.error());
            reading_ = *control_path;
            auto loaded = co_await load_local_control(
              files_,
              spec_,
              next.shard,
              *control_path,
              budget_,
              limits_,
              work_);
            if (!loaded) {
                if (loaded.error().code() != errc::not_found)
                    co_return runtime::failure(loaded.error());
                missing(*control_path);
            } else {
                ++found_->controls;
                const auto& value = std::get<local_shard_control>(
                  loaded->value.payload());
                found_->zero_prefix = found_->zero_prefix
                                      && initial_control(*loaded);
                found_->has_payload = found_->has_payload
                                      || !initial_control(*loaded);
                next.head = value.wal_head;
                next.wal_high = value.wal_high;
                if (!value.wal_head) {
                    ++found_->headless_controls;
                    if (value.checkpoint) missing(*control_path);
                }
                if (value.wal_head) {
                    auto head_path = paths_.wal(
                      next.shard, value.wal_head->incarnation);
                    if (!head_path)
                        co_return runtime::failure(head_path.error());
                    reading_ = std::move(*head_path);
                    auto head = co_await load_local_wal_head(
                      files_,
                      spec_,
                      next.shard,
                      *value.wal_head,
                      budget_,
                      limits_,
                      work_);
                    if (!head) {
                        if (head.error().code() == errc::not_found)
                            missing(*reading_);
                        else
                            co_return runtime::failure(head.error());
                    }
                }
                if (value.checkpoint) {
                    auto root_path = paths_.sequence_file(
                      next.shard,
                      local_sequence_file::checkpoint,
                      value.checkpoint->sequence().value());
                    if (!root_path)
                        co_return runtime::failure(root_path.error());
                    reading_ = std::move(*root_path);
                    auto checkpoint = co_await load_local_checkpoint_root(
                      files_,
                      spec_,
                      next.shard,
                      *value.checkpoint,
                      budget_,
                      limits_,
                      work_);
                    if (!checkpoint) {
                        if (checkpoint.error().code() == errc::not_found)
                            missing(*reading_);
                        else
                            co_return runtime::failure(checkpoint.error());
                    } else {
                        next.wal_floor = std::get<local_checkpoint_root>(
                                           checkpoint->value.payload())
                                           .end.incarnation();
                    }
                }
            }
        }
        reading_.reset();
        co_return runtime::result<void>{};
    }
    void missing(const runtime::file_path& at) {
        if (!missing_) missing_ = at;
    }
    void finish(const frame& frame) {
        if (frame.kind == node::root) {
            if (!(frame.seen & 2U)) missing(*frame.path);
        } else if (frame.kind == node::shard) {
            const std::uint16_t needed = static_cast<std::uint16_t>(
              (spec_.controls() ? 1U | 2U | 8U | 16U | 32U : 0U)
              | (spec_.stores_data() ? 4U : 0U));
            if ((frame.seen & needed) != needed) missing(*frame.path);
        } else if (frame.kind == node::checkpoints && !(frame.seen & 1U))
            missing(*frame.path);
        else if (frame.kind == node::segment && (frame.seen & 7U) != 7U) {
            // Creation publishes the descriptor, then the data file, then the
            // publication: without a publication a prefix of the others is an
            // interrupted creation; any other gap is missing data.
            const bool creation = !(frame.seen & 12U)
                                  && (!(frame.seen & 2U) || (frame.seen & 1U));
            if (creation)
                ++found_->interrupted_creations;
            else
                missing(*frame.path);
        }
    }
    void keep(
      local_temporary_place place,
      const frame& at,
      local_temporary_identity identity,
      std::uint64_t sequence = 0) noexcept {
        if (!temporaries_ || !temporaries_->kept) return;
        if (temporaries_->kept->full()) {
            ++temporaries_->beyond;
            return;
        }
        temporaries_->kept->push(
          local_temporary{
            at.shard,
            temporaries_->device,
            place,
            identity.attempt,
            at.segment.value_or(local_segment_name{}),
            sequence,
            identity.generation});
    }
    seastar::future<runtime::result<void>>
    entry_at(frame& frame, const runtime::directory_entry& entry) {
        const auto& name = entry.name.value();
        auto path = local_child_path(*frame.path, entry.name);
        if (!path) co_return runtime::failure(path.error());
        auto descend = [&](
                         node kind,
                         std::optional<std::uint32_t> shard = {},
                         std::optional<std::uint8_t> bucket = {},
                         std::optional<local_segment_name> segment = {}) {
            if (entry.kind != runtime::file_kind::directory)
                return seastar::make_ready_future<runtime::result<void>>(
                  runtime::failure(path_error(errc::wrong_context)));
            return push(*path, kind, &frame, shard, bucket, segment);
        };
        const auto regular = [&]() -> runtime::result<void> {
            if (entry.kind != runtime::file_kind::regular)
                return runtime::failure(path_error(errc::wrong_context));
            return {};
        };
        const auto unsupported = [] {
            return runtime::failure(path_error(errc::unsupported_format));
        };
        switch (frame.kind) {
        case node::root:
            switch (local_root_entry_of(spec_, name)) {
            case local_root_entry::broker_file:
                if (spec_.mount_marker && name == spec_.mount_marker->value())
                    root_->mount_marker_seen = true;
                co_return regular();
            case local_root_entry::broker_entry:
                co_return runtime::result<void>{};
            case local_root_entry::identity_temporary: {
                // An identity is published once, as its first generation.
                const auto temp = parse_local_temporary_name(
                  name, runtime::file_name::make("store.meta").value());
                if (!temp || temp->generation.value() != 1) break;
                if (auto valid = regular(); !valid) co_return valid;
                // An identity is authoritative only once published: nothing
                // is written under the root before then, so a temporary,
                // whole or cut in its write, holds nothing a start or an
                // initialization reads. It is removed, unread.
                keep(local_temporary_place::store, frame, *temp);
                co_return runtime::result<void>{};
            }
            case local_root_entry::identity:
                root_->storage_entries = true;
                frame.seen |= 1U;
                co_return regular();
            case local_root_entry::shards:
                root_->storage_entries = true;
                frame.seen |= 2U;
                co_return co_await descend(node::shards);
            case local_root_entry::none:
                break;
            }
            root_->storage_entries = true;
            co_return unsupported();
        case node::shards: {
            // Each shard's directory is a walk of its own (shard()).
            auto shard = parse_local_shard_name(name);
            if (!shard || *shard >= spec_.identity.shard_count)
                co_return unsupported();
            if (shards_seen_.test(*shard))
                co_return runtime::failure(path_error(errc::malformed_data));
            shards_seen_.set(*shard);
            ++root_->shards;
            if (entry.kind != runtime::file_kind::directory)
                co_return runtime::failure(path_error(errc::wrong_context));
            co_return runtime::result<void>{};
        }
        case node::shard:
            if (spec_.controls()) {
                if (name == "control") {
                    frame.seen |= 1U;
                    co_return regular();
                }
                if (name == "wal") {
                    frame.seen |= 2U;
                    co_return co_await descend(node::wal);
                }
                if (name == "checkpoints") {
                    frame.seen |= 8U;
                    co_return co_await descend(node::checkpoints);
                }
                if (name == "decisions") {
                    frame.seen |= 16U;
                    co_return co_await descend(node::decisions);
                }
                if (name == "deletions") {
                    frame.seen |= 32U;
                    co_return co_await descend(node::deletions);
                }
                if (name == "wal-spares")
                    co_return co_await descend(node::wal_spares);
                if (name == local_journal_directory) {
                    if (entry.kind != runtime::file_kind::directory)
                        co_return runtime::failure(
                          path_error(errc::wrong_context));
                    co_return runtime::result<void>{};
                }
                // The shard's control reserve, which a start makes again
                // when it is not whole: zeros, and no payload.
                if (name == "reserve") {
                    if (auto valid = regular(); !valid) co_return valid;
                    co_return co_await held_before_head(frame, *path);
                }
                if (
                  auto temp = parse_local_temporary_name(
                    name, runtime::file_name::make("control").value());
                  temp) {
                    if (auto valid = regular(); !valid) co_return valid;
                    keep(local_temporary_place::control, frame, *temp);
                    if (temp->generation.value() != 1) {
                        found_->has_payload = true;
                        found_->zero_prefix = false;
                        co_return runtime::result<void>{};
                    }
                    auto loaded = co_await load_local_control(
                      files_,
                      spec_,
                      frame.shard,
                      *path,
                      budget_,
                      limits_,
                      work_,
                      temp->generation);
                    if (!loaded) {
                        // Only an initialization publishes generation 1, and
                        // its publisher syncs the temporary before the
                        // rename: one that does not decode was cut in its
                        // own write and holds nothing.
                        const auto code = loaded.error().code();
                        if (
                          code == errc::malformed_data
                          || code == errc::corrupt_data
                          || code == errc::truncated_data)
                            co_return runtime::result<void>{};
                        co_return runtime::failure(loaded.error());
                    }
                    const bool initial = initial_control(*loaded);
                    found_->zero_prefix = found_->zero_prefix && initial;
                    found_->has_payload = found_->has_payload || !initial;
                    co_return runtime::result<void>{};
                }
            }
            if (spec_.stores_data() && name == "segments") {
                frame.seen |= 4U;
                co_return co_await descend(node::segments);
            }
            if (spec_.stores_data() && name == "segment-spares")
                co_return co_await descend(node::segment_spares);
            co_return unsupported();
        case node::wal:
        case node::segments: {
            auto bucket = parse_local_bucket(name);
            if (!bucket) co_return unsupported();
            co_return co_await descend(
              frame.kind == node::wal ? node::wal_bucket : node::segment_bucket,
              {},
              *bucket);
        }
        case node::segment_bucket: {
            // A segment being removed is known by its directory's name and
            // is not entered: its removal may have taken any of its files.
            if (parse_local_deleting_name(name, frame.bucket)) {
                if (entry.kind != runtime::file_kind::directory)
                    co_return runtime::failure(path_error(errc::wrong_context));
                found_->has_payload = true;
                ++found_->deleting_segments;
                co_return runtime::result<void>{};
            }
            auto segment = parse_local_segment_name(name, frame.bucket);
            if (!segment) co_return unsupported();
            found_->has_payload = true;
            co_return co_await descend(node::segment, {}, {}, *segment);
        }
        case node::wal_bucket: {
            if (auto valid = regular(); !valid) co_return valid;
            found_->has_payload = true;
            auto id = parse_local_wal_name(name, frame.bucket);
            if (!id && name.size() > 24) {
                auto target = runtime::file_name::make(
                  std::string_view{name}.substr(0, name.size() - 24));
                if (
                  target && parse_local_temporary_name(name, *target)
                  && parse_local_wal_name(target->value(), frame.bucket))
                    co_return runtime::result<void>{};
            }
            if (!id) co_return unsupported();
            if (local_wal_high::from_incarnation(*id).value() > frame.wal_high)
                co_return runtime::failure(path_error(errc::wrong_context));
            if (frame.head && frame.head->incarnation == *id)
                co_return runtime::result<void>{};
            // A name below the durable cutoff's file is a reclaimed file whose
            // removal was undone or is owed; the reopen removes it unread.
            if (frame.wal_floor && id->canonical_less(*frame.wal_floor))
                co_return runtime::result<void>{};
            auto loaded_file = co_await read_local_metadata_file(
              files_,
              spec_.root,
              *path,
              budget_,
              limits_,
              work_,
              local_metadata_extent::first_envelope);
            if (!loaded_file) co_return runtime::failure(loaded_file.error());
            const auto size = loaded_file->bytes.size();
            bytes::fragmented_buffer_parser input{
              std::move(loaded_file->bytes)};
            auto memory = metadata_file_budget(input, limits_, work_);
            if (!memory)
                co_return runtime::failure(path_error(memory.error().code()));
            auto claims = co_await probe_local_metadata(
              input,
              spec_.identity.metadata_alignment,
              *memory,
              work_,
              {},
              codec::input_boundary::complete);
            if (!claims)
                co_return runtime::failure(path_error(claims.error().code()));
            if (
              claims->header.owner() != spec_.shard_owner(frame.shard).value()
              || claims->header.kind() != local_metadata_kind::wal_descriptor
              || claims->wal_incarnation != *id)
                co_return runtime::failure(path_error(errc::wrong_context));
            if (!frame.head && loaded_file->file_bytes != size.value())
                missing(*path);
            co_return co_await held_before_head(frame, *path);
        }
        case node::segment:
            if (name == "descriptor") {
                frame.seen |= 1U;
                co_return regular();
            }
            if (name == "data") {
                frame.seen |= 2U;
                co_return regular();
            }
            if (name == "published") {
                frame.seen |= 4U;
                co_return regular();
            }
            if (name == "objects") co_return co_await descend(node::objects);
            for (const auto& [target, place] :
                 {std::pair{"descriptor", local_temporary_place::descriptor},
                  std::pair{"data", local_temporary_place::data},
                  std::pair{"published", local_temporary_place::published}}) {
                if (
                  auto temp = parse_local_temporary_name(
                    name, runtime::file_name::make(target).value())) {
                    if (auto valid = regular(); !valid) co_return valid;
                    keep(place, frame, *temp);
                    co_return runtime::result<void>{};
                }
            }
            co_return unsupported();
        case node::checkpoints:
            if (name == "evidence") {
                frame.seen |= 1U;
                co_return co_await descend(node::evidence);
            }
            [[fallthrough]];
        case node::objects:
        case node::evidence:
        case node::decisions:
        case node::deletions: {
            if (auto valid = regular(); !valid) co_return valid;
            found_->has_payload = true;
            // An object of a segment exists only after its publication.
            if (frame.kind == node::objects) frames_[depth_ - 2].seen |= 8U;
            const bool metadata = frame.kind == node::evidence
                                  || frame.kind == node::decisions
                                  || frame.kind == node::deletions;
            if (parse_local_sequence_name(name, metadata))
                co_return runtime::result<void>{};
            if (name.size() > 24) {
                auto target = runtime::file_name::make(
                  std::string_view{name}.substr(0, name.size() - 24));
                if (target) {
                    const auto temp = parse_local_temporary_name(name, *target);
                    const auto sequence = parse_local_sequence_name(
                      target->value(), metadata);
                    if (temp && sequence) {
                        keep(
                          sequence_place(frame.kind), frame, *temp, *sequence);
                        co_return runtime::result<void>{};
                    }
                }
            }
            co_return unsupported();
        }
        case node::wal_spares:
        case node::segment_spares: {
            // A spare is never read: its name says what it is.
            if (auto valid = regular(); !valid) co_return valid;
            found_->has_payload = true;
            const bool spare = frame.kind == node::wal_spares
                                 ? parse_local_wal_spare(name).has_value()
                                 : parse_local_segment_spare(name).has_value();
            if (spare && frame.kind == node::wal_spares)
                co_return co_await held_before_head(frame, *path);
            if (spare) co_return runtime::result<void>{};
            co_return unsupported();
        }
        }
        co_return unsupported();
    }
    // A file of a shard with no WAL head yet: what it holds counts toward the
    // WAL its first start fills (local_store_report::headless_held).
    seastar::future<runtime::result<void>>
    held_before_head(const frame& at, const runtime::file_path& path) {
        if (at.head) co_return runtime::result<void>{};
        auto found = co_await files_.stat(path);
        if (!found) co_return runtime::failure(found.error());
        // Its blocks, not its size: a file made by allocating its whole
        // range and then writing zeros holds the range from the start.
        found_->headless_held = found_->headless_held
                                  .checked_add(found->allocated)
                                  .value_or(found_->headless_held);
        co_return runtime::result<void>{};
    }
    static local_temporary_place sequence_place(node kind) noexcept {
        switch (kind) {
        case node::objects:
            return local_temporary_place::object;
        case node::evidence:
            return local_temporary_place::evidence;
        case node::decisions:
            return local_temporary_place::decision;
        case node::deletions:
            return local_temporary_place::deletion;
        default:
            return local_temporary_place::checkpoint;
        }
    }
    Backend& files_;
    const local_device_spec& spec_;
    workload_budget& budget_;
    local_store_io_limits limits_;
    codec::cooperative_work& work_;
    local_paths paths_;
    local_temporary_sink* temporaries_;
    std::array<frame, local_inspection_levels> frames_;
    std::size_t depth_{0};
    std::bitset<maximum_local_shards> shards_seen_;
    // What the walk finds: the root's, or one shard's.
    local_root_found* root_{nullptr};
    local_shard_found* found_{nullptr};
    // The file or directory being read, where it is not the entry the walk is
    // at; and the first found missing or without entries of its own.
    std::optional<runtime::file_path> reading_, missing_;
};
} // namespace detail

// A device's report from the walk of its root and the walks of the shards its
// root lists, folded in shard order: the root's failure first, then the
// shards'. Fails with a failure that says nothing of what the store holds.
[[nodiscard]] inline runtime::result<local_store_report> local_store_found(
  const local_device_spec& spec,
  const local_root_found& root,
  const local_shard_found& shards) {
    local_store_report report;
    report.identity_present = root.identity_present;
    report.has_payload = shards.has_payload;
    report.controls = shards.controls;
    report.headless_controls = shards.headless_controls;
    report.headless_held = shards.headless_held;
    report.interrupted_creations = shards.interrupted_creations;
    report.deleting_segments = shards.deleting_segments;
    if (root.failure || shards.failure) {
        const auto& failure = root.failure ? *root.failure : *shards.failure;
        if (!detail::classify_store_error(report, failure))
            return runtime::failure(failure);
        report.place = root.failure ? root.place : shards.place;
        return report;
    }
    // The owner found the marker before this walk: its device has gone from
    // under the root since.
    if (spec.mount_marker && !root.mount_marker_seen)
        return runtime::failure(
          runtime::make_file_error(
            runtime::file_failure_code(
              runtime::file_failure_detail::device_gone),
            runtime::file_failure_detail::device_gone));
    report.bootstrap_compatible
      = shards.zero_prefix && !report.has_payload
        && (report.identity_present || !root.storage_entries);
    const auto& missing = root.missing ? root.missing : shards.missing;
    if (!root.storage_entries && !report.identity_present)
        report.state = local_store_state::pristine;
    else if (
      !report.identity_present || missing.has_value()
      || root.shards != spec.identity.shard_count
      || shards.walked != shards.asked
      || (spec.controls() && report.controls != shards.walked)) {
        report.state = local_store_state::incomplete;
        report.place = missing ? missing : spec.root;
    } else
        report.state = local_store_state::existing;
    return report;
}

// Walks `spec`'s root into `into` (local_root_found), keeping there each
// temporary it accepts. Fails only when the device set, the limits or the
// owner refuse the walk; what the walk met is in `into`.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<void>> inspect_local_root(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work,
  local_root_found& into,
  local_temporary_sink* temporaries) {
    if (auto valid = validate_local_device_spec(spec); !valid)
        co_return runtime::failure(valid.error());
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    auto ownership = co_await owner.validate(spec);
    if (!ownership) co_return runtime::failure(ownership.error());
    detail::local_namespace_scan<Backend> scan{
      files, spec, budget, limits, work, temporaries};
    co_await scan.root(into);
    co_return runtime::result<void>{};
}
// Walks shards/`shard` on `spec`'s device, which its root's walk listed, into
// `into`, keeping in `temporaries` each temporary it accepts but a WAL
// file's. The device's owner was validated by its root's walk, under the same
// exclusion.
template<runtime::file_system_backend Backend>
seastar::future<> inspect_local_shard(
  Backend& files,
  const local_device_spec& spec,
  std::uint32_t shard,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work,
  local_shard_found& into,
  local_temporary_sink* temporaries) {
    detail::local_namespace_scan<Backend> scan{
      files, spec, budget, limits, work, temporaries};
    co_await scan.shard(shard, into);
}

// A device's published identity as found, before any owner or alignment is
// expected.
struct local_found_identity final {
    local_store_context owner;
    local_store_identity identity;
};
// Reads `root`'s store.meta under the caller's lock on it, or answers none: a
// temporary of it is never read, since until the rename publishes it nothing
// names the store it was for. A store.meta that does not decode fails with its
// code. Reads only.
template<runtime::file_system_backend Backend>
seastar::future<runtime::result<std::optional<local_found_identity>>>
find_local_identity(
  Backend& files,
  const runtime::file_path& root,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    using output = std::optional<local_found_identity>;
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    auto paths = local_paths::make(root);
    if (!paths) co_return runtime::failure(paths.error());
    auto store = paths->store();
    if (!store) co_return runtime::failure(store.error());
    auto published = co_await load_found_local_identity(
      files, root, *store, budget, limits, work);
    if (!published) {
        if (published.error().code() == errc::not_found) co_return output{};
        co_return runtime::failure(published.error());
    }
    co_return output{local_found_identity{
      published->value.header().owner(),
      std::get<local_store_identity>(published->value.payload())}};
}
} // namespace kwaque::storage
