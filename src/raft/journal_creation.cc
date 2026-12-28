#include "src/raft/journal_creation.h"

#include "src/base/error.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/model/identity.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/runtime/error.h"
#include "src/runtime/first_failure.h"
#include "src/storage/local_paths.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <exception>
#include <memory>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::raft {
namespace {
// How many are written at once.
constexpr std::size_t groups_a_write = 64;

struct beginning final {
    bytes::fragmented_buffer configuration, command;
    std::array<journal_entry_view, 2> entries;
    journal_batch batch;
    seastar::future<runtime::result<void>> reported{batch.reported()};
};

runtime::result<void> begin_group(
  journal& log,
  model::broker_id broker,
  journal_groups& with,
  group_id id,
  beginning& into) {
    const auto refused = [](errc reason) {
        return runtime::failure(
          runtime::operation_error{reason, runtime::operation_kind::journal});
    };
    auto group = log.group(id);
    if (!group) return runtime::failure(group.error());
    const voter_key self{broker, with.mint()};
    const auto members = group_configuration::make({.voters = {self}});
    if (!members)
        return refused(
          to_errc(members.error()).value_or(errc::invalid_argument));
    auto configuration = encode_configuration_entry(*members);
    if (!configuration) return refused(configuration.error().code());
    auto command = with.first_command(id);
    if (!command) return runtime::failure(command.error());
    into.configuration = std::move(*configuration);
    into.command = std::move(*command);
    const log_term term{log.start_number()};
    into.entries = {
      journal_entry_view{term, entry_kind::configuration, &into.configuration},
      journal_entry_view{term, entry_kind::command, &into.command}};
    into.batch.put_hard_state(
      *group,
      {.term = term, .vote = self, .commit = {}, .replica = self.replica});
    into.batch.append(*group, into.entries);
    return {};
}
} // namespace

seastar::future<runtime::result<void>>
begin_groups(journal& log, model::broker_id broker, journal_groups& with) {
    for (auto left = with.ids; !left.empty();) {
        const auto some = left.first(std::min(left.size(), groups_a_write));
        left = left.subspan(some.size());
        std::vector<std::unique_ptr<beginning>> made;
        std::vector<seastar::future<runtime::result<void>>> accepted;
        made.reserve(some.size());
        accepted.reserve(some.size());
        for (const auto id : some) {
            made.push_back(std::make_unique<beginning>());
            if (
              auto begun = begin_group(log, broker, with, id, *made.back());
              !begun)
                co_return begun;
        }
        // Nothing suspends between them, so they go in one write.
        for (const auto& one : made)
            accepted.push_back(log.write(one->batch));
        runtime::first_failure failed;
        for (std::size_t i = 0; i != made.size(); ++i) {
            // One that was refused is reported to nobody.
            bool taken = false;
            try {
                const auto answer = co_await std::move(accepted[i]);
                failed.observe(answer);
                taken = answer.has_value();
            } catch (...) {
                failed.observe(std::current_exception());
            }
            if (taken) failed.observe(co_await std::move(made[i]->reported));
        }
        if (failed.failed()) co_return storage::detail::settled(failed);
    }
    co_return runtime::result<void>{};
}

} // namespace kwaque::raft
