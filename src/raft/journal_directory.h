#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/snapshot_pages.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/first_failure.h"
#include "src/storage/device_latch.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_paths.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"
#include "src/storage/zeroed_file.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace kwaque::raft {

// The directory that holds a shard's journal, its groups' snapshots and nothing
// else. A journal that runs changes no name in it but those of the snapshots;
// what else does is here: its making, a start that finds the set to be of
// another number or size than the one asked for, and the removal of the
// snapshots' files that no marker names and of what a making left unfinished.
template<runtime::file_system_backend Backend>
class journal_directory final {
public:
    // `root` is the store's, and `path` the directory, below it.
    journal_directory(
      Backend& files,
      runtime::file_path root,
      runtime::file_path path,
      storage::device_latch_ptr latch,
      journal_reading how)
      : files_(files)
      , root_(std::move(root))
      , path_(std::move(path))
      , latch_(std::move(latch))
      , how_(std::move(how)) {}
    journal_directory(const journal_directory&) = delete;
    journal_directory& operator=(const journal_directory&) = delete;
    journal_directory(journal_directory&&) = delete;
    journal_directory& operator=(journal_directory&&) = delete;
    ~journal_directory() = default;

    // Opens the files of the set, for a read that changes nothing: a name that
    // is neither the journal's nor a snapshot's is refused (unsupported_format)
    // and told by unknown(). Holds the handles of `budget`, for the set and for
    // a repair, until release(), if it is not refused. With more files than are
    // asked for, those in use and enough of the others stay; where the first
    // are too many, it is refused (out_of_range), and least_files() says how
    // many would do.
    seastar::future<runtime::result<std::vector<journal_file>>>
    open(storage::workload_budget& budget, codec::cooperative_work& work) {
        std::vector<journal_file> opened;
        runtime::first_failure failed;
        try {
            failed.observe(co_await list(work));
            if (!failed.failed()) failed.observe(hold_handles(budget));
            if (!failed.failed() && present_.size() > how_.config.files)
                failed.observe(co_await choose(budget, work));
            // Nothing is allocated while an open file has no owner.
            opened.reserve(present_.size());
            for (const auto number : present_) {
                if (failed.failed()) break;
                auto file = co_await open_file(number, true);
                if (file)
                    opened.push_back(std::move(*file));
                else
                    failed.observe(file.error());
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!failed.failed()) co_return std::move(opened);
        static_cast<void>(co_await close_files(opened));
        release();
        const auto why = storage::detail::settled(failed);
        co_return runtime::failure(why.error());
    }
    [[nodiscard]] const std::optional<runtime::file_name>&
    unknown() const noexcept {
        return unknown_;
    }
    [[nodiscard]] std::uint32_t least_files() const noexcept {
        return least_files_;
    }

    // What its files are read and made as.
    [[nodiscard]] const journal_reading& reading() const noexcept {
        return how_;
    }

    // Opens any of its files to be read, for as long as this is there.
    [[nodiscard]] journal_opener reader() {
        return [this](runtime::file_name name) {
            return files_.open(
              path_of(name), {.access = runtime::file_access::read_only});
        };
    }

    // Unlinks every file of a snapshot that no group's newest marker names, and
    // what an interrupted publication left: of a journal that repair() was done
    // with, and is refused before it, since a marker that is not durable yet
    // names nothing after the next power loss, and the files of the one before
    // it would be gone. One that stays without failing the device is left for a
    // later start, and counted. The names are not durable before fit() ends.
    seastar::future<runtime::result<std::uint32_t>>
    sweep(const journal_state& state, codec::cooperative_work& work) {
        if (state.start_number == 0)
            co_return runtime::failure(
              storage::detail::path_error(errc::invalid_argument));
        std::uint32_t left = 0;
        const auto swept = co_await each_name(
          work,
          [&](this auto, const runtime::directory_entry& entry)
            -> seastar::future<runtime::result<void>> {
              const auto name = parse_snapshot_name(entry.name.value());
              if (!name || (!name->temporary && names(state, name->file)))
                  co_return runtime::result<void>{};
              const auto gone = co_await unlink(entry.name);
              if (gone) co_return gone;
              if (storage::fails_device(gone.error())) co_return gone;
              ++left;
              co_return runtime::result<void>{};
          });
        if (!swept) co_return runtime::failure(swept.error());
        co_return left;
    }

    // repair_journal() with the handles it asks for.
    seastar::future<runtime::result<void>> repair(
      recovered_journal& found,
      storage::zero_chunk& zeros,
      codec::cooperative_work& work) {
        const auto& state = found.state();
        std::vector<journal_file> ordinary;
        runtime::first_failure failed;
        try {
            const auto count = std::min<std::size_t>(state.run.size(), 2);
            ordinary.reserve(count);
            for (std::size_t i = 0; i != count; ++i) {
                const auto& use = state.run[state.run.size() - 1 - i];
                auto file = co_await open_file(
                  state.files[use.file].number, false);
                if (!file) {
                    failed.observe(file.error());
                    break;
                }
                ordinary.push_back(std::move(*file));
            }
            if (!failed.failed())
                failed.observe(
                  co_await repair_journal(
                    found,
                    how_,
                    ordinary.front().file,
                    count == 2 ? &ordinary.back().file : nullptr,
                    latch_,
                    zeros,
                    work));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await close_files(ordinary));
        co_return storage::detail::settled(failed);
    }

    // Makes the set what was asked for, as far as that takes no file from the
    // log: the free files of another size are made again, and as many are added
    // or removed as it takes. A file refused for space, descriptors or
    // admission is left as it is, or out, for a later start, and counted; none
    // of that touches a file in use. The names are durable when it ends.
    seastar::future<runtime::result<std::uint32_t>> fit(
      journal_state& state,
      storage::zero_chunk& zeros,
      byte_count write_allocation,
      codec::cooperative_work& work) {
        runtime::first_failure failed;
        try {
            auto fitted = co_await fit_files(
              state, zeros, write_allocation, work);
            if (fitted) co_return fitted;
            failed.observe(fitted.error());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        const auto why = storage::detail::settled(failed);
        co_return runtime::failure(why.error());
    }

    // Why the last of the files that fit() counted is not there, or not of its
    // size.
    [[nodiscard]] const std::optional<runtime::operation_error>&
    refusal() const noexcept {
        return refusal_;
    }

    // What unlinking every file here gives back.
    seastar::future<runtime::result<byte_count>>
    holds(codec::cooperative_work& work) {
        byte_count held;
        const auto summed = co_await each_name(
          work,
          [&](this auto, const runtime::directory_entry& entry)
            -> seastar::future<runtime::result<void>> {
              const auto found = co_await files_.stat(path_of(entry.name));
              if (!found) co_return runtime::failure(found.error());
              held = held.checked_add(found->allocated).value_or(held);
              co_return runtime::result<void>{};
          });
        if (!summed) co_return runtime::failure(summed.error());
        co_return held;
    }

    // Unlinks every file here: for a set that open() opened, so that no name
    // here is another's, and that a read found never begun, whose files are
    // closed. fit() makes the next one, and the names' ends durable.
    seastar::future<runtime::result<void>>
    clear(codec::cooperative_work& work) {
        present_.clear();
        surplus_.clear();
        leftover_.clear();
        co_return co_await each_name(
          work, [this](const runtime::directory_entry& entry) {
              return unlink(entry.name);
          });
    }
    // Writes the first file's header, once what a new journal begins with is
    // durable behind it: from then on there is a journal.
    seastar::future<runtime::result<void>> begin(journal_incarnation_id use) {
        auto first = co_await open_file(0, true);
        if (!first) co_return runtime::failure(first.error());
        runtime::first_failure failed;
        try {
            failed.observe(co_await begin_journal(*first, how_, use, latch_));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await close(first->file));
        co_return storage::detail::settled(failed);
    }

    // The handles are the journal's own from here on.
    void release() noexcept { handles_.reset(); }

private:
    runtime::result<void> hold_handles(storage::workload_budget& budget) {
        auto held = budget.try_reserve(journal_handles_bytes);
        if (!held) return runtime::failure(held.error());
        if (
          auto handles = held->try_acquire_handles(
            journal_start_handles(how_.config));
          !handles)
            return runtime::failure(handles.error());
        handles_ = std::move(*held);
        return {};
    }
    seastar::future<runtime::result<std::uint32_t>> fit_files(
      journal_state& state,
      storage::zero_chunk& zeros,
      byte_count write_allocation,
      codec::cooperative_work& work) {
        // Nothing is allocated while an open file has no owner.
        state.files.reserve(how_.config.files);
        state.free.reserve(how_.config.files);
        // Of those there are, resized to no other size.
        std::uint32_t refused = 0;
        for (const auto number : leftover_) {
            if (
              auto gone = co_await unlink(journal_temporary_name(number));
              !gone)
                co_return runtime::failure(gone.error());
        }
        leftover_.clear();
        for (const auto number : surplus_) {
            if (auto gone = co_await unlink(journal_file_name(number)); !gone)
                co_return runtime::failure(gone.error());
        }
        surplus_.clear();
        auto others = state.free;
        others.insert(others.end(), state.dirty.begin(), state.dirty.end());
        for (const auto file : others) {
            auto& old = state.files[file];
            if (old.capacity == how_.config.file_bytes) continue;
            const auto made = co_await try_to_make(
              old.number, true, zeros, write_allocation, work);
            if (!made) co_return runtime::failure(made.error());
            if (!*made) {
                ++refused;
                continue;
            }
            // The repair's handles are free by now.
            auto opened = co_await open_file(old.number, true);
            if (!opened) co_return runtime::failure(opened.error());
            const auto closed = co_await close(old.file);
            // A file moves only into a new object.
            std::destroy_at(&old);
            std::construct_at(&old, std::move(*opened));
            if (std::erase(state.dirty, file) != 0) state.free.push_back(file);
            if (!closed) co_return runtime::failure(closed.error());
        }
        for (std::uint32_t number = 0;
             state.files.size() < how_.config.files && refused == 0;
             ++number) {
            if (
              std::ranges::contains(state.files, number, &journal_file::number))
                continue;
            const auto made = co_await try_to_make(
              number, false, zeros, write_allocation, work);
            if (!made) co_return runtime::failure(made.error());
            if (!*made) break;
            auto opened = co_await open_file(number, true);
            if (!opened) co_return runtime::failure(opened.error());
            state.free.push_back(
              static_cast<std::uint32_t>(state.files.size()));
            state.files.push_back(std::move(*opened));
        }
        // Names that a dead process left may be readable and not durable, and
        // what is written under them would be gone with them.
        if (auto durable = co_await sync(); !durable)
            co_return runtime::failure(durable.error());
        co_return refused + how_.config.files
          - static_cast<std::uint32_t>(state.files.size());
    }

    // False where there is no room for it now.
    seastar::future<runtime::result<bool>> try_to_make(
      std::uint32_t number,
      bool over,
      storage::zero_chunk& zeros,
      byte_count write_allocation,
      codec::cooperative_work& work) {
        const auto made = co_await make_file(
          number, over, zeros, write_allocation, work);
        if (made) co_return true;
        if (!comes_back(made.error())) co_return runtime::failure(made.error());
        refusal_ = made.error();
        co_return false;
    }

    static bool comes_back(const runtime::operation_error& why) noexcept {
        const auto detail = runtime::file_detail(why);
        return storage::refuses_space(why)
               || detail == runtime::file_failure_detail::descriptor_limit
               || detail
                    == runtime::file_failure_detail::admission_not_dispatched;
    }
    // Closed when it ends, whatever it answers.
    static seastar::future<runtime::result<void>>
    close(runtime::file& file) noexcept {
        runtime::first_failure failed;
        try {
            failed.observe(co_await file.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_return storage::detail::settled(failed);
    }
    [[nodiscard]] runtime::file_path
    path_of(const runtime::file_name& name) const {
        return storage::local_child_path(path_, name).value();
    }

    seastar::future<runtime::result<void>> list(codec::cooperative_work& work) {
        if (
          auto there = co_await storage::inspect_local_path(
            files_, root_, path_, runtime::file_kind::directory, work);
          !there)
            co_return there;
        const auto listed = co_await each_name(
          work, [this](const runtime::directory_entry& entry) {
              return seastar::make_ready_future<runtime::result<void>>(
                sort(entry));
          });
        std::ranges::sort(present_);
        co_return listed;
    }
    runtime::result<void> sort(const runtime::directory_entry& entry) {
        const bool regular = entry.kind == runtime::file_kind::regular;
        if (
          const auto name = parse_journal_name(entry.name.value());
          name && regular) {
            (name->temporary ? leftover_ : present_).push_back(name->number);
            return {};
        }
        if (regular && parse_snapshot_name(entry.name.value())) return {};
        unknown_ = entry.name;
        return runtime::failure(
          storage::detail::path_error(errc::unsupported_format));
    }
    // Shows `see` every name, some at a time: a group with much state has many.
    template<typename See>
    seastar::future<runtime::result<void>>
    each_name(codec::cooperative_work& work, See see) {
        auto opened = co_await files_.open_directory(path_);
        if (!opened) co_return runtime::failure(opened.error());
        auto cursor = std::move(*opened);
        runtime::first_failure failed;
        try {
            for (bool end = false; !end && !failed.failed();) {
                failed.observe(co_await storage::detail::path_checkpoint(work));
                if (failed.failed()) break;
                const auto page = co_await cursor.next({});
                failed.observe(page);
                if (failed.failed()) break;
                end = page->end();
                for (const auto& entry : page->entries()) {
                    failed.observe(co_await see(entry));
                    if (failed.failed()) break;
                }
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await cursor.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_return storage::detail::settled(failed);
    }
    // Whether the newest marker of the file's group names it.
    [[nodiscard]] static bool
    names(const journal_state& state, const snapshot_file& file) noexcept {
        const auto group = state.groups.find(file.of.group);
        if (group == state.groups.end() || group->second->replica() != file.of)
            return false;
        const auto& newest = group->second->snapshot();
        return newest && newest->snapshot.last_index == file.last_index
               && file.ordinal < newest->snapshot.file_count;
    }
    seastar::future<runtime::result<journal_file>>
    open_file(std::uint32_t number, bool synchronous) {
        auto opened = co_await files_.open(
          path_of(journal_file_name(number)),
          {.access = runtime::file_access::read_write,
           .synchronous = synchronous});
        if (!opened) co_return runtime::failure(opened.error());
        auto file = std::move(*opened);
        byte_count capacity;
        runtime::first_failure failed;
        try {
            const auto size = co_await file.size();
            failed.observe(size);
            if (size) capacity = byte_count{*size};
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!failed.failed())
            co_return journal_file{number, capacity, std::move(file)};
        static_cast<void>(co_await close(file));
        const auto why = storage::detail::settled(failed);
        co_return runtime::failure(why.error());
    }
    // Of more files than are asked for, the ones to go on with. One handle at a
    // time: there are not enough for all.
    seastar::future<runtime::result<void>>
    choose(storage::workload_budget& budget, codec::cooperative_work& work) {
        std::vector<std::uint32_t> begun, others;
        for (const auto number : present_) {
            auto file = co_await open_file(number, false);
            if (!file) co_return runtime::failure(file.error());
            bool used = false;
            runtime::first_failure failed;
            try {
                const auto told = co_await names_a_use(
                  *file, how_, budget, work);
                failed.observe(told);
                used = told && *told;
            } catch (...) {
                failed.observe(std::current_exception());
            }
            static_cast<void>(co_await close(file->file));
            if (failed.failed()) co_return failed.outcome();
            (used ? begun : others).push_back(number);
        }
        // Two besides those in use: one for the groups' own records, which free
        // the others, and one for the commands that relieve a full device.
        const auto needed = begun.size() + 2;
        if (needed > how_.config.files) {
            least_files_ = static_cast<std::uint32_t>(
              std::min(needed, present_.size()));
            co_return runtime::failure(
              storage::detail::path_error(errc::out_of_range));
        }
        const auto kept = others.begin()
                          + static_cast<std::ptrdiff_t>(
                            how_.config.files - begun.size());
        surplus_.assign(kept, others.end());
        present_ = std::move(begun);
        present_.insert(present_.end(), others.begin(), kept);
        std::ranges::sort(present_);
        co_return runtime::result<void>{};
    }

    // Under a name of its own until it is whole.
    seastar::future<runtime::result<void>> make_file(
      std::uint32_t number,
      bool over,
      storage::zero_chunk& zeros,
      byte_count write_allocation,
      codec::cooperative_work& work) {
        const auto temporary = path_of(journal_temporary_name(number));
        bool left = false;
        const auto made = co_await storage::detail::make_zeroed_file(
          files_,
          latch_,
          temporary,
          how_.config.file_bytes,
          write_allocation,
          zeros,
          work,
          left);
        if (!made) co_return made;
        const auto named = storage::latched(
          latch_,
          co_await files_.rename(
            temporary,
            path_of(journal_file_name(number)),
            over ? runtime::file_rename_policy::replace
                 : runtime::file_rename_policy::no_replace));
        if (!named)
            static_cast<void>(
              co_await storage::detail::unmake_file(files_, latch_, temporary));
        co_return named;
    }
    seastar::future<runtime::result<void>> unlink(runtime::file_name name) {
        co_return storage::latched(
          latch_, co_await storage::detail::unlink_file(files_, path_of(name)));
    }
    seastar::future<runtime::result<void>> sync() {
        co_return storage::latched(
          latch_, co_await files_.sync_directory(path_));
    }

    Backend& files_;
    runtime::file_path root_, path_;
    storage::device_latch_ptr latch_;
    journal_reading how_;
    std::optional<storage::workload_reservation> handles_;
    // By their numbers: the files, those too many, and what an interrupted
    // making left.
    std::vector<std::uint32_t> present_, surplus_, leftover_;
    std::optional<runtime::file_name> unknown_;
    std::uint32_t least_files_{0};
    std::optional<runtime::operation_error> refusal_;
};

} // namespace kwaque::raft
