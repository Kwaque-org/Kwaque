#include "src/raft/journal_reclaim.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <new>
#include <utility>

namespace kwaque::raft {
namespace {

// Entries gathered for one write, as they lie in a record: one group with the
// most that is carried, or many with little.
constexpr std::uint64_t gathered_most = 64_KiB;
// What each group counts for beside its entries.
constexpr std::uint64_t gathered_group = 256;
// An entry of no data takes sixteen bytes in a record and its view and its
// empty buffer here; one of eight, the least that takes an allocation, less
// than six times what it takes there. So does a group what it counts for.
constexpr byte_count gathered_bytes{6 * (gathered_most + gathered_group)};
// How often a group that moved on is read again before it is snapshotted, which
// may cost far more than these reads.
constexpr unsigned carry_tries = 4;
// What was refused is asked again after this.
constexpr std::chrono::seconds refused_for{1};
} // namespace

journal_reclaimer::~journal_reclaimer() {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-RECLAIMER-STOPPED"},
      !started_ || stopped_,
      "a reclaimer was destroyed while it worked");
}

runtime::result<storage::workload_charge> journal_reclaimer::charge(
  const storage::workload_budget& budget, const journal_config& config) {
    static_assert(
      sizeof(carry::head) + sizeof(bytes::fragmented_buffer)
        + sizeof(journal_entry_view)
      <= 96);
    // With its places, the first piece of each of its lists, its report and
    // what the lists of all of them take for it.
    static_assert(
      sizeof(carry) + sizeof(journal_change) + 512 <= 6 * gathered_group);
    const auto gathered = storage::reservation_units(budget, gathered_bytes);
    if (!gathered) return runtime::failure(gathered.error());
    const auto read = journal::read_charge(
      budget,
      config,
      byte_count{
        gathered_most + journal_entries_record_bytes
        + config.alignment.bytes().value()});
    if (!read) return runtime::failure(read.error());
    return *gathered + *read;
}

void journal_reclaimer::start() {
    assert_current();
    started_ = true;
    log_.on_need([this]() noexcept { changed_.signal(); });
    running_ = seastar::with_scheduling_group(
      providers_.budget->scheduling_group(), [this] { return run(); });
}

seastar::future<> journal_reclaimer::stop() {
    assert_current();
    log_.on_need({});
    stopping_ = true;
    stop_.request_abort();
    changed_.signal();
    co_await std::exchange(running_, seastar::make_ready_future<>());
    static_cast<void>(again_.cancel());
    stopped_ = true;
}

seastar::future<> journal_reclaimer::run() {
    bool files_first = false;
    while (!stopping_) {
        // What a carry could do was looked for. Every write the journal
        // reports comes by here, and each look is at every group.
        if (waits_for_it_ && again_.linked()) {
            co_await changed_.when();
            continue;
        }
        const auto before = given_up_;
        const bool refused = again_.linked();
        try {
            for (const bool files : {files_first, !files_first}) {
                const auto needs = log_.needs();
                if (files ? !needs.oldest_file : !needs.histories) continue;
                co_await (files ? free_oldest() : relieve());
                if (stopping_) break;
                if (given_up_ == before) continue;
                files_first = !files;
                break;
            }
        } catch (const std::bad_alloc&) {
            hold_back();
        } catch (...) {
            stopping_ = true;
            runtime::first_failure why;
            why.observe(std::current_exception());
            providers_.failed(why);
        }
        waits_for_it_ = refused && given_up_ == before;
        // What helped may have to be done again; what did not waits until
        // something is another.
        if (given_up_ == before && !stopping_) co_await changed_.when();
    }
}

void journal_reclaimer::hold_back() noexcept {
    const auto& deadlines = log_.deadlines();
    const auto at = deadlines.now().checked_add(
      runtime::duration_of(refused_for));
    static_cast<void>(again_.cancel());
    if (
      !at
      || deadlines.arm(again_, *at, runtime::deadline_wheel::precision::exact)
           == runtime::deadline_wheel::insertion::due)
        changed_.signal();
}

bool journal_reclaimer::shrinks(const group_log& group) noexcept {
    const auto entries = group.last_index().value()
                         - group.first_index().value() + 1;
    const auto records = (entries + journal_record_entries_max - 1)
                         / journal_record_entries_max;
    const std::uint64_t held = group.records().size();
    return held > records
           && 2 * (held - records) * record_place_charge.value()
                >= group.histories().value();
}

seastar::future<> journal_reclaimer::free_oldest() {
    std::vector<std::pair<runtime::file_position, group_log_ptr>> holders;
    log_.each_group([&](const group_log_ptr& group) {
        if (log_.holds_oldest(*group))
            holders.emplace_back(group->first_record()->value.position, group);
    });
    co_await seastar::coroutine::maybe_yield();
    std::ranges::sort(
      holders, {}, &std::pair<runtime::file_position, group_log_ptr>::first);
    std::vector<group_log_ptr> light, heavy;
    for (auto& [position, group] : holders) {
        const bool few = is_light(*group);
        (few ? light : heavy).push_back(std::move(group));
        co_await seastar::coroutine::maybe_yield();
    }
    for (auto& group :
         co_await carry_all(std::move(light), &journal_needs::oldest_file))
        heavy.push_back(std::move(group));
    for (auto& group : heavy) {
        // Which file is the oldest changes with the last of them.
        if (!log_.needs().oldest_file) co_return;
        // One that moved on, or left, holds nothing back.
        const auto ended = co_await snapshot(std::move(group));
        if (ended != snapshot_end::marked && ended != snapshot_end::unneeded)
            co_return;
    }
}

seastar::future<> journal_reclaimer::relieve() {
    if (again_.linked()) co_return co_await relieve_by_carries();
    // Of the groups that can give anything up, the one that holds the most.
    group_log_ptr most;
    log_.each_group([&](const group_log_ptr& group) noexcept {
        if (
          group->last_index() >= group->first_index()
          && (!most || group->histories() > most->histories()))
            most = group;
    });
    if (!most) co_return;
    if (shrinks(*most) && is_light(*most))
        if ((co_await carry_all({most}, &journal_needs::histories)).empty())
            co_return;
    static_cast<void>(co_await snapshot(std::move(most)));
}

seastar::future<> journal_reclaimer::relieve_by_carries() {
    std::vector<group_log_ptr> groups;
    log_.each_group([&](const group_log_ptr& group) {
        if (group->last_index() >= group->first_index() && shrinks(*group))
            groups.push_back(group);
    });
    std::ranges::sort(
      groups, std::ranges::greater{}, [](const group_log_ptr& group) {
          return group->histories();
      });
    for (auto& group : groups) {
        if (is_light(*group)) {
            static_cast<void>(co_await carry_all(
              {std::move(group)}, &journal_needs::histories));
            co_return;
        }
        co_await seastar::coroutine::maybe_yield();
    }
}

seastar::future<snapshot_end> journal_reclaimer::snapshot(group_log_ptr group) {
    if (stopping_) co_return snapshot_end::stopped;
    if (again_.linked()) co_return snapshot_end::refused;
    const auto ended = co_await providers_.snapshot(std::move(group));
    switch (ended) {
    case snapshot_end::marked:
        ++given_up_;
        break;
    case snapshot_end::unneeded:
        break;
    case snapshot_end::refused:
        hold_back();
        // What a carry can do meanwhile is looked for at once.
        changed_.signal();
        break;
    case snapshot_end::stopped:
        stopping_ = true;
        break;
    }
    co_return ended;
}

seastar::future<std::vector<group_log_ptr>> journal_reclaimer::carry_all(
  std::vector<group_log_ptr> groups, bool journal_needs::* need) {
    std::vector<group_log_ptr> left;
    if (groups.empty()) co_return left;
    left.reserve(groups.size());
    const auto held = providers_.budget->try_reserve(gathered_bytes);
    if (!held) {
        hold_back();
        co_return left;
    }
    carries gathered;
    std::uint64_t bytes = 0;
    // Those whose group moved on since they were read.
    std::vector<group_log_ptr> moved;
    moved.reserve(groups.size());
    const auto most = log_.carried_most();
    for (auto& group : groups) {
        if (bytes + group->retained(most) + gathered_group > gathered_most) {
            co_await write(std::exchange(gathered, {}), moved);
            bytes = 0;
        }
        if (stopping_ || !(log_.needs().*need)) break;
        // It may have grown since it was looked at, and while that was written.
        const auto more = group->retained(most);
        if (more > most) {
            left.push_back(std::move(group));
            continue;
        }
        auto made = co_await read(group);
        if (made.how == came::unread) {
            // What the device lost of it, its machine still has.
            ++statistics_.unread;
            left.push_back(std::move(group));
        } else if (made.how == came::moved) {
            ++statistics_.dropped;
            moved.push_back(std::move(group));
        } else if (made.how == came::whole) {
            gathered.push_back(std::move(made.entries));
            bytes += more + gathered_group;
        } else {
            break;
        }
    }
    co_await write(std::move(gathered), moved);
    // Alone, so that nothing is read between its read and its write, and once
    // what was on its way is durable: one command that comes just then costs no
    // snapshot. One that moves on all the time is too busy to be carried.
    for (auto& group : std::exchange(moved, {})) {
        for (unsigned tries = 0;; ++tries) {
            if (tries == carry_tries) {
                left.push_back(std::move(group));
                break;
            }
            if (!group->at_rest() && log_.writes()) co_await changed_.when();
            if (stopping_ || !(log_.needs().*need)) co_return left;
            if (!is_light(*group)) {
                left.push_back(std::move(group));
                break;
            }
            auto made = co_await read(group);
            if (made.how == came::moved) {
                ++statistics_.dropped;
                continue;
            }
            if (made.how == came::whole) {
                carries alone;
                alone.push_back(std::move(made.entries));
                co_await write(std::move(alone), moved);
                if (moved.empty()) break;
                moved.clear();
                continue;
            }
            if (made.how == came::unread) {
                ++statistics_.unread;
                left.push_back(std::move(group));
            }
            break;
        }
    }
    co_return left;
}

seastar::future<journal_reclaimer::read_group>
journal_reclaimer::read(group_log_ptr group) {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-CARRY-LIGHT"},
      is_light(*group),
      "more of a group was to be read than is carried");
    auto made = std::make_unique<carry>();
    made->group = group;
    made->first = group->first_index();
    made->last = group->last_index();
    made->replacements = group->replacements();
    const auto same = [&] {
        return group->first_index() == made->first
               && group->accepted_index() == made->last
               && group->replacements() == made->replacements;
    };
    codec::cooperative_work work{codec::limits::defaults(), stop_};
    for (auto index = made->first; index <= made->last;) {
        if (!same()) co_return read_group{came::moved, nullptr};
        // One record at a time: what the budget holds.
        const auto* after = group->records().after(index);
        const auto end = after ? std::min(after->from, next(made->last))
                               : next(made->last);
        const auto part = co_await log_.entries(
          group,
          index,
          end,
          byte_count{2 * gathered_most},
          *providers_.budget,
          work);
        if (!part) {
            const auto code = part.error().code();
            if (code == errc::aborted || code == errc::closed) {
                stopping_ = true;
                co_return read_group{came::refused, nullptr};
            }
            if (code == errc::resource_exhausted || code == errc::queue_full) {
                hold_back();
                co_return read_group{came::refused, nullptr};
            }
            providers_.unread(*group, part.error());
            co_return read_group{came::unread, nullptr};
        }
        if (part->end != journal_read_end::read)
            co_return read_group{came::moved, nullptr};
        for (const auto& entry : part->entries) {
            made->data.push_back(entry.data.copy());
            made->heads.push_back({entry.term, entry.kind});
        }
        index = log_index{index.value() + part->entries.size()};
    }
    if (!same()) co_return read_group{came::moved, nullptr};
    made->views.reserve(made->data.size());
    for (std::size_t i = 0; i != made->data.size(); ++i)
        made->views.push_back(
          {made->heads[i].term, made->heads[i].kind, &made->data[i]});
    made->batch.carry(
      std::move(group), made->first, made->views, made->replacements);
    co_return read_group{came::whole, std::move(made)};
}

seastar::future<>
journal_reclaimer::write(carries made, std::vector<group_log_ptr>& moved) {
    if (made.empty()) co_return;
    std::vector<seastar::future<runtime::result<void>>> reports;
    reports.reserve(made.size());
    moved.reserve(moved.size() + made.size());
    std::exception_ptr thrown;
    // Called one behind the other, so that one write takes them all.
    for (auto& one : made) {
        try {
            auto reported = one->batch.reported();
            const auto taken = co_await log_.write(one->batch);
            if (taken) {
                reports.push_back(std::move(reported));
            } else if (taken.error().code() == errc::closed) {
                stopping_ = true;
            } else if (taken.error().code() == errc::resource_exhausted) {
                hold_back();
            } else {
                ++statistics_.dropped;
                moved.push_back(one->group);
            }
        } catch (...) {
            // Those accepted are the journal's until they are reported.
            thrown = std::current_exception();
            break;
        }
    }
    for (auto& report : reports)
        if (const auto durable = co_await std::move(report); durable) {
            ++statistics_.carried;
            ++given_up_;
        } else {
            stopping_ = true;
        }
    if (!reports.empty()) ++statistics_.carries;
    if (thrown) std::rethrow_exception(thrown);
}

} // namespace kwaque::raft
