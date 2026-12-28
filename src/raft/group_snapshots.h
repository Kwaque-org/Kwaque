#pragma once

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/error.h"
#include "src/codec/limits.h"
#include "src/codec/xxh3.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/storage/device_latch.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_publication.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zeroed_file.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/noncopyable_function.hh>

#include <algorithm>
#include <cstdint>
#include <exception>
#include <list>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

namespace kwaque::raft {

struct snapshot_statistics final {
    std::uint64_t marked{0}, refused{0};
    // Of the marked ones' files.
    std::uint64_t bytes{0};
    // Files that no marker names and that could not be unlinked: the next
    // start's to remove.
    std::uint64_t left{0};
};

// Why a group's snapshot was refused.
struct snapshot_refusal final {
    group_id group;
    runtime::operation_error why;
};

// Writes the snapshots of a shard's groups beside their journal, one at a time,
// and keeps the newest of each group.
//
// A snapshot is files of pages, each file published whole under a name that no
// other has. It counts only once its marker is durable, and the marker gives up
// the only other copy of what it holds: so every file is read again before
// that, as a start will read it, and the one before it goes only after. A file
// that no marker names is nothing: an attempt that fails unlinks its own, and
// the next start those of one that was cut short.
template<runtime::file_system_backend Backend>
class group_snapshots final : public runtime::shard_affine {
    struct pinned final {
        group_replica of;
        snapshot_reference reference;
        std::uint64_t pins{0};
        // Another one's marker is durable: its files go with the last pin.
        bool superseded{false};
    };
    // As few as there are readers.
    using pinned_ones = std::list<pinned>;

public:
    struct providers final {
        // The journal's, which its charge() counts one snapshot in.
        storage::workload_budget* budget;
        storage::local_store_context owner;
        // Shared with the journal and every other owner on the device.
        storage::device_latch_ptr latch;
        // The group's state as of an applied entry above that one, at the end
        // of its record: waits for such a one.
        seastar::noncopyable_function<
          seastar::future<runtime::result<snapshot_point>>(
            group_log_ptr, log_index above, seastar::abort_source&)>
          take;
        // Told the first failure that ends the journal's use: the device's, or
        // a file that reads back as something else.
        seastar::noncopyable_function<void(
          const runtime::first_failure&) noexcept>
          failed{};
    };

    // A group's newest snapshot, whose files stay while it is held.
    class held_snapshot final {
    public:
        held_snapshot(held_snapshot&& other) noexcept
          : of_(std::exchange(other.of_, nullptr))
          , at_(other.at_)
          , chain_(other.chain_) {}
        held_snapshot& operator=(held_snapshot&&) = delete;
        held_snapshot(const held_snapshot&) = delete;
        held_snapshot& operator=(const held_snapshot&) = delete;
        ~held_snapshot() {
            if (of_) of_->unpin(at_);
        }
        [[nodiscard]] const snapshot_reference& reference() const noexcept {
            return at_->reference;
        }
        // Its pages, whose memory `budget` holds; open() them first.
        [[nodiscard]] std::unique_ptr<snapshot_pages> pages(
          storage::workload_budget& budget,
          codec::cooperative_work& work) const {
            return std::make_unique<snapshot_pages>(
              at_->of, reference(), of_->open_, budget, work);
        }
        [[nodiscard]] entry_chain chain() const noexcept { return chain_; }

    private:
        friend class group_snapshots;
        held_snapshot(
          group_snapshots& of,
          typename pinned_ones::iterator at,
          entry_chain chain) noexcept
          : of_(&of)
          , at_(at)
          , chain_(chain) {
            ++at_->pins;
        }
        group_snapshots* of_;
        typename pinned_ones::iterator at_;
        entry_chain chain_;
    };

    // `root` is the store's, and `directory` the journal's, below it. The
    // journal outlives it.
    group_snapshots(
      Backend& files,
      runtime::file_path root,
      runtime::file_path directory,
      journal& log,
      providers with)
      : files_(files)
      , root_(std::move(root))
      , directory_(std::move(directory))
      , log_(log)
      , providers_(std::move(with))
      , open_([this](runtime::file_name name) {
          return files_.open(
            path_of(name), {.access = runtime::file_access::read_only});
      }) {}
    group_snapshots(const group_snapshots&) = delete;
    group_snapshots& operator=(const group_snapshots&) = delete;
    group_snapshots(group_snapshots&&) = delete;
    group_snapshots& operator=(group_snapshots&&) = delete;
    ~group_snapshots() {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SNAPSHOTS-CLOSED"},
          closed_ && pinned_.empty(),
          "a shard's snapshots were destroyed before their close ended");
    }

    // Writes the group's state as it is once an entry above its newest snapshot
    // ends a record, and gives up the entries that it holds.
    [[nodiscard]] seastar::future<snapshot_end> write(group_log_ptr group) {
        assert_current();
        const auto holder = operations_.try_hold();
        if (!holder || failed_) co_return snapshot_end::stopped;
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SNAPSHOT-ALONE"},
          !std::exchange(writing_, true),
          "two snapshots were written at once");
        const auto done = seastar::defer(
          [this]() noexcept { writing_ = false; });
        const auto older = newest_of(*group);
        const auto above = std::max(
          older ? older->last_index : log_index{},
          log_index{group->first_index().value() - 1});
        if (group->last_index() <= above) co_return snapshot_end::unneeded;
        // It may be another's by the time that the point is there.
        const auto of = group->replica();
        auto point = co_await settled(
          [&] { return providers_.take(group, above, stop_); });
        if (!point) co_return judge(of.group, point.error());
        attempt made{.of = of, .point = std::move(*point)};
        const auto ended = co_await settled([&] { return write(group, made); });
        // The walk ends before anything else is done.
        made.point.state.reset();
        if (ended && *ended) {
            ++statistics_.marked;
            statistics_.bytes += made.reference->state_bytes.value();
            refusal_.reset();
            if (older)
                co_await supersede({of, older->last_index, older->file_count});
            co_return failed_ ? snapshot_end::stopped : snapshot_end::marked;
        }
        // One whose marker was accepted may be named by it.
        if (!made.marked)
            co_await unlink({of, made.point.at.last_index, made.begun});
        if (ended) co_return snapshot_end::unneeded;
        // Whatever ended the journal is told by it.
        if (made.marked) co_return snapshot_end::stopped;
        if (made.differs) fail(ended.error());
        co_return judge(of.group, ended.error());
    }

    // The group's newest snapshot, or nothing while it has none that is
    // durable.
    [[nodiscard]] std::optional<held_snapshot> newest(const group_log& group) {
        assert_current();
        const auto& held = group.snapshot();
        if (!held) return std::nullopt;
        auto at = pinned_of(group.replica(), held->snapshot.last_index);
        if (at == pinned_.end())
            at = pinned_.insert(at, {group.replica(), held->snapshot});
        return held_snapshot{*this, at, held->chain};
    }

    [[nodiscard]] const snapshot_statistics& statistics() const noexcept {
        return statistics_;
    }
    // Of the last one, if it was refused.
    [[nodiscard]] const std::optional<snapshot_refusal>&
    refusal() const noexcept {
        return refusal_;
    }

    // Writes nothing more: one that is being written ends at its next page, and
    // is unlinked. Every held one was let go before.
    [[nodiscard]] seastar::future<> close() {
        assert_current();
        stop_.request_abort();
        co_await operations_.close();
        closed_ = true;
    }

private:
    // Of the working set, what one page's encoding may take.
    static constexpr byte_count encoding_bytes{192_KiB};

    struct attempt final {
        group_replica of;
        snapshot_point point;
        snapshot_root root{point.configuration, {}};
        // The files begun, of which any may be there.
        std::uint32_t begun{0};
        std::optional<snapshot_reference> reference{};
        // Its files read back as something else.
        bool differs{false};
        // Its marker was accepted: only a start can tell what became of it.
        bool marked{false};
    };
    // The files of one snapshot by which they are named.
    struct named final {
        group_replica of;
        log_index last_index;
        std::uint32_t files;
    };

    [[nodiscard]] static std::optional<snapshot_reference>
    newest_of(const group_log& group) noexcept {
        const auto& held = group.snapshot();
        return held ? std::optional{held->snapshot} : std::nullopt;
    }
    [[nodiscard]] typename pinned_ones::iterator
    pinned_of(const group_replica& of, log_index last_index) noexcept {
        return std::ranges::find_if(pinned_, [&](const pinned& one) {
            return one.of == of && one.reference.last_index == last_index;
        });
    }
    [[nodiscard]] static std::unexpected<runtime::operation_error>
    refused(errc code) noexcept {
        return runtime::failure(
          runtime::operation_error{code, runtime::operation_kind::journal});
    }
    [[nodiscard]] runtime::file_path
    path_of(const runtime::file_name& name) const {
        return storage::local_child_path(directory_, name).value();
    }

    // Of a call that may throw what an allocation does. It is made in here: one
    // that was begun before would go on with nobody there.
    template<typename Call>
    static std::invoke_result_t<Call> settled(Call call) {
        runtime::first_failure thrown;
        try {
            co_return co_await call();
        } catch (...) {
            thrown.observe(std::current_exception());
        }
        const auto why = storage::detail::settled(thrown);
        co_return runtime::failure(why.error());
    }

    // Whether its marker is durable; false where the group did not take it.
    seastar::future<runtime::result<bool>>
    write(group_log_ptr group, attempt& made) {
        codec::cooperative_work work{codec::limits::defaults(), stop_};
        // One that is begun and refused at its end takes the last of the room
        // from everybody else, each time that it is tried.
        const auto space = co_await files_.space(directory_);
        if (!space) co_return runtime::failure(space.error());
        if (space->available() < made.point.bytes)
            co_return runtime::failure(
              runtime::make_file_error(
                errc::resource_exhausted,
                runtime::file_failure_detail::no_space));
        auto ahead = made.point.state->next();
        while (!made.reference) {
            KWAQUE_INVARIANT(
              invariant_id{"KQ-SNAPSHOT-FILES"},
              made.root.files.size() != snapshot_files_max,
              "a group's state is larger than a snapshot holds");
            const auto published = co_await publish(made, ahead, work);
            if (!published) co_return runtime::failure(published.error());
        }
        // Nothing below needs the state.
        made.point.state.reset();
        const auto sound = co_await read_back(made, work);
        if (!sound) co_return runtime::failure(sound.error());
        co_return co_await mark(std::move(group), made);
    }

    seastar::future<runtime::result<void>> publish(
      attempt& made,
      std::optional<snapshot_objects>& ahead,
      codec::cooperative_work& work) {
        const auto ordinal = made.begun;
        const auto name = snapshot_file_name(
          {made.of, made.point.at.last_index, ordinal});
        storage::local_file_publisher<Backend> publisher{
          files_,
          *providers_.budget,
          {.owner = providers_.owner,
           .root = root_,
           .parent = directory_,
           .name = name,
           .policy = runtime::file_rename_policy::no_replace,
           .current = std::nullopt}};
        publisher.share_device_latch(providers_.latch);
        ++made.begun;
        runtime::first_failure failure;
        std::optional<runtime::file_name> temporary;
        try {
            auto outcome = co_await publisher.publish_stream(
              {providers_.owner,
               storage::local_publication_generation::make(1).value(),
               std::nullopt},
              filler{this, &made, &ahead, ordinal},
              byte_count{
                snapshot_file_pages_max * snapshot_page_bytes_max.value()},
              snapshot_working_bytes,
              work);
            if (outcome.temporary_may_exist) temporary = outcome.temporary;
            failure = std::move(outcome.failure);
        } catch (...) {
            failure.observe(std::current_exception());
        }
        try {
            failure.observe(co_await publisher.close());
        } catch (...) {
            failure.observe(std::current_exception());
        }
        if (temporary)
            co_await leaving(1, [&] { return unlink_file(*temporary); });
        co_return storage::detail::settled(failure);
    }
    // Writes one file: pages as long as there are any and it has room, and the
    // root page behind the last one.
    struct filler final {
        group_snapshots* of;
        attempt* made;
        std::optional<snapshot_objects>* ahead;
        std::uint32_t ordinal;
        seastar::future<runtime::result<byte_count>> operator()(
          storage::local_publication_stream& out,
          codec::cooperative_work& work) {
            return of->fill(out, *made, *ahead, ordinal, work);
        }
    };
    seastar::future<runtime::result<byte_count>> fill(
      storage::local_publication_stream& out,
      attempt& made,
      std::optional<snapshot_objects>& ahead,
      std::uint32_t ordinal,
      codec::cooperative_work& work) {
        codec::xxh3_128_hasher digest;
        std::uint32_t pages = 0;
        for (; ahead && pages != snapshot_file_pages_max; ++pages) {
            if (stop_.abort_requested()) co_return refused(errc::aborted);
            auto page = co_await encode_snapshot_page(
              made.point.at,
              {.objects = ahead->objects,
               .place = {ordinal, pages},
               .count = ahead->count,
               .width = ahead->width,
               .first = ahead->first},
              std::move(ahead->encoded),
              work,
              encoding_bytes,
              bytes::charge);
            if (!page) co_return refused(page.error().code());
            for (const auto part : *page)
                digest.update(part.data(), part.size());
            if (auto put = co_await out.append(std::move(*page)); !put)
                co_return runtime::failure(put.error());
            ahead.reset();
            ahead = made.point.state->next();
        }
        auto& files = made.root.files;
        const auto before = out.written();
        const codec::immutable_object_digest held{std::move(digest).final()};
        if (ahead || pages == snapshot_file_pages_max) {
            files.push_back({pages, before, held});
            co_return before;
        }
        const auto size = snapshot_root_bytes(
          made.root.configuration, ordinal + 1);
        if (!size) co_return refused(size.error().code());
        files.push_back(
          {pages + 1, byte_count{before.value() + size->value()}, held});
        auto root = co_await encode_snapshot_root(
          made.point.at, made.root, work, encoding_bytes, bytes::charge);
        if (!root) co_return refused(root.error().code());
        if (auto put = co_await out.append(std::move(root->bytes)); !put)
            co_return runtime::failure(put.error());
        made.reference = root->reference;
        co_return out.written();
    }

    // What a start would make of it, from the device.
    seastar::future<runtime::result<void>>
    read_back(attempt& made, codec::cooperative_work& work) {
        snapshot_pages pages{
          made.of, *made.reference, open_, *providers_.budget, work};
        runtime::first_failure failure;
        try {
            failure.observe(co_await pages.open(made.point.at.chain));
            while (!failure.failed() && !pages.ended())
                failure.observe(co_await pages.next());
        } catch (...) {
            failure.observe(std::current_exception());
        }
        made.differs = pages.damage().has_value();
        co_await pages.close();
        co_return storage::detail::settled(failure);
    }

    seastar::future<runtime::result<bool>>
    mark(group_log_ptr group, attempt& made) {
        const auto index = made.point.at.last_index;
        journal_batch batch;
        batch.mark_snapshot(
          group,
          {made.of.group,
           snapshot_marker_kind::taken,
           *made.reference,
           made.point.at.chain,
           std::move(made.root.configuration)});
        batch.compact(group, index);
        auto reported = batch.reported();
        if (auto taken = co_await log_.write(batch); !taken) {
            // The group left, or a snapshot from elsewhere passed this one.
            if (taken.error().code() == errc::invalid_argument) co_return false;
            co_return runtime::failure(taken.error());
        }
        made.marked = true;
        const auto durable = co_await std::move(reported);
        if (!durable) co_return runtime::failure(durable.error());
        co_return true;
    }

    // What an attempt that ended so leaves to do. The device's failure ends the
    // journal's use; what is refused may be asked again.
    [[nodiscard]] snapshot_end
    judge(group_id group, const runtime::operation_error& why) noexcept {
        if (storage::fails_device(why)) fail(why);
        if (
          failed_ || log_.failure().failed() || stop_.abort_requested()
          || why.code() == errc::closed)
            return snapshot_end::stopped;
        // Space, quota, memory or descriptors; units of the budget or of the
        // device; a file of an attempt before it whose unlink failed.
        if (
          why.code() == errc::resource_exhausted
          || why.code() == errc::queue_full
          || why.code() == errc::already_exists) {
            ++statistics_.refused;
            refusal_ = snapshot_refusal{group, why};
            return snapshot_end::refused;
        }
        fail(why);
        return snapshot_end::stopped;
    }
    void fail(const runtime::operation_error& why) noexcept {
        if (std::exchange(failed_, true)) return;
        runtime::first_failure told;
        told.observe(why);
        if (providers_.failed) providers_.failed(told);
    }

    // Files that stay are the next start's to remove, unless their device
    // failed: what they were part of is done or given up all the same. So is
    // one that no memory was left to unlink.
    seastar::future<> unlink(const named& files) noexcept {
        return leaving(files.files, [&] { return unlink_all(files); });
    }
    template<typename Call>
    seastar::future<> leaving(std::uint32_t files, Call call) noexcept {
        return seastar::futurize_invoke(std::move(call))
          .handle_exception([this, files](const std::exception_ptr&) noexcept {
              statistics_.left += files;
          });
    }
    seastar::future<> unlink_all(named files) {
        for (std::uint32_t ordinal = 0; ordinal != files.files; ++ordinal)
            co_await leaving(1, [&] {
                return unlink_file(
                  snapshot_file_name({files.of, files.last_index, ordinal}));
            });
    }
    seastar::future<> unlink_file(runtime::file_name name) {
        if (failed_) co_return;
        if (
          co_await storage::detail::unmake_file(
            files_, providers_.latch, path_of(name)))
            co_return;
        ++statistics_.left;
        if (const auto device = storage::latch_proof(providers_.latch); !device)
            fail(device.error());
    }

    seastar::future<> supersede(const named& older) noexcept {
        const auto held = pinned_of(older.of, older.last_index);
        if (held == pinned_.end()) return unlink(older);
        held->superseded = true;
        return seastar::make_ready_future<>();
    }
    void unpin(typename pinned_ones::iterator at) noexcept {
        if (--at->pins != 0) return;
        const auto gone = *at;
        pinned_.erase(at);
        if (!gone.superseded) return;
        // Nobody waits for it but the close, before which every held one is let
        // go.
        if (auto holder = operations_.try_hold())
            static_cast<void>(
              unlink(
                {gone.of, gone.reference.last_index, gone.reference.file_count})
                .finally([holder = std::move(*holder)] {}));
        else
            statistics_.left += gone.reference.file_count;
    }

    Backend& files_;
    runtime::file_path root_, directory_;
    journal& log_;
    providers providers_;
    journal_opener open_;
    pinned_ones pinned_;
    snapshot_statistics statistics_;
    std::optional<snapshot_refusal> refusal_;
    seastar::abort_source stop_;
    seastar::gate operations_;
    bool writing_{false}, failed_{false}, closed_{false};
};

} // namespace kwaque::raft
