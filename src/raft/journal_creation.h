#pragma once

#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/model/identity.h"
#include "src/raft/journal.h"
#include "src/raft/journal_directory.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"
#include "src/storage/local_paths.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/util/noncopyable_function.hh>

#include <exception>
#include <memory>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::raft {

// The groups that a journal is made with, of each of which this broker's
// replica is the only member.
struct journal_groups final {
    std::span<const group_id> ids;
    seastar::noncopyable_function<replica_incarnation_id() noexcept> mint;
    // A group's first command, asked for once each and in order.
    seastar::noncopyable_function<runtime::result<bytes::fragmented_buffer>(
      group_id)>
      first_command;
};

// Writes what each of them begins with, in the journal's first term: the vote
// of its member, its configuration at index 1 and its first command at index 2.
[[nodiscard]] seastar::future<runtime::result<void>>
begin_groups(journal&, model::broker_id, journal_groups&);

// Makes the journal of a directory that open() opened and a read found never
// begun, whose files are closed. What an earlier making left there goes first.
// The header of the first file is written last and alone, over everything the
// journal begins with: so a making that was cut, wherever that was, left a
// directory that reads as never begun, and is made again. `write_allocation` is
// the most that a write of its zeros takes in one piece.
template<runtime::file_system_backend Backend>
[[nodiscard]] seastar::future<runtime::result<void>> create_journal(
  journal_directory<Backend>& directory,
  journal::providers with,
  journal_groups groups,
  byte_count write_allocation,
  codec::cooperative_work& work) {
    if (auto cleared = co_await directory.clear(work); !cleared)
        co_return cleared;
    const auto use = with.mint();
    const auto& how = directory.reading();
    const auto broker = how.owner.broker();
    journal_state state;
    std::unique_ptr<journal> log;
    runtime::first_failure failed;
    try {
        const auto missing = co_await directory.fit(
          state, *with.zeros, write_allocation, work);
        failed.observe(missing);
        if (missing && *missing != 0)
            failed.observe(directory.refusal().value());
        directory.release();
        if (!failed.failed()) {
            // From where the first file's header will end. Its digest is for
            // the file after it, which nothing here begins.
            state.run.push_back(
              {.file = 0,
               .sequence = 1,
               .incarnation = use,
               .header
               = codec::immutable_object_digest{codec::content_digest{}},
               .end = runtime::file_position{
                 how.config.alignment.bytes().value()}});
            std::erase(state.free, 0U);
            state.start_number = 1;
            auto made = journal::make(std::move(with), how.config, state);
            failed.observe(made);
            if (made) log = std::move(*made);
        }
        if (log) failed.observe(co_await log->start());
        if (log && !failed.failed())
            failed.observe(co_await begin_groups(*log, broker, groups));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (log) {
        failed.observe(co_await log->close());
        KWAQUE_INVARIANT(
          invariant_id{"KQ-JOURNAL-FIRST-FILE"},
          failed.failed() || log->files_in_use() == 1,
          "a new journal's groups did not fit its first file");
    }
    failed.observe(co_await close_files(state.files));
    if (failed.failed()) co_return storage::detail::settled(failed);
    co_return co_await directory.begin(use);
}

} // namespace kwaque::raft
