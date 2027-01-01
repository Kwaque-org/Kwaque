#include "src/simulation/tests/journal_history_run.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/log_model.h"
#include "src/runtime/fault.h"
#include "src/runtime/first_failure.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"

#include <seastar/core/abort_source.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/defer.hh>

#include <algorithm>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::simulation::testing {
namespace {
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
constexpr std::uint32_t group_count = journal_history_groups;
constexpr std::uint32_t file_count = 6;
// The least there may be: four of the smallest cohorts.
constexpr std::uint64_t file_bytes = 128 * unit;
// The most that a history puts into one batch.
constexpr std::uint64_t batch_bytes = 120'000;

journal_config history_config() {
    auto config = small_journal();
    config.groups = group_count;
    config.files = file_count;
    config.file_bytes = byte_count{file_bytes};
    config.cohort_bytes = byte_count{32 * unit};
    return config;
}
constexpr group_id id_of(std::uint32_t group) {
    return group + 1 == group_count ? group_id{group_kind::shard_catalog, 0}
                                    : vnode(group);
}

// A group as some batch left it. None where the group is not there.
using group_ptr = std::shared_ptr<const log_model>;
using groups = std::array<group_ptr, group_count>;

class history_run final {
public:
    history_run(
      const simulated& with,
      const journal_history& history,
      const journal_cuts& cuts,
      journal_history_report& report)
      : with_(with)
      , history_(history)
      , cuts_(cuts)
      , report_(report)
      , places_(history.header.places + 1) {}

    void run() {
        try {
            go();
        } catch (...) {
            const auto what = std::current_exception();
            leave();
            std::rethrow_exception(what);
        }
    }

private:
    // What is left open is closed. What cannot be is left behind: it would end
    // the process, and with it what went wrong before.
    void leave() noexcept {
        try {
            with_.drive.supply->cut.reset();
            if (shard_ && shard_->log) static_cast<void>(shard_->close());
            forget_calls();
            if (shard_) shard_->end();
        } catch (...) {
            for (auto& one : calls_)
                static_cast<void>(new std::shared_ptr<call>{std::move(one)});
            static_cast<void>(shard_.release());
        }
    }
    void go() {
        shard_ = with_.journal(
          history_config(),
          {.free_files = file_count - 1,
           .synchronous = !history_.header.forgets});
        taken_.reserve(maximum_journal_calls);
        states_.push_back({});

        for (auto& ever : ever_)
            ever.emplace_back();
        fill();
        served_number_ = shard_->log->start_number();
        if (cuts_.dead || cuts_.listing) watch();
        shard_->on_failure = [this](const runtime::first_failure&) noexcept {
            failed_at_ = writes_asked();
        };
        started_at_ = device_changes(with_.files);
        arm();
        for (const auto& call : history_.calls) {
            make(call);
            if (!go_on()) return;
            while_up([this] { check(false); });
        }
        settle();
        if (!go_on()) return;
        while_up([this] { check(true); });
        // At rest, with every entry in a snapshot, the log is one file and
        // nothing of the groups' histories but a configuration each.
        for (unsigned rounds = 0;;) {
            with_.drive.supply->cut.reset();
            reclaim(true);
            settle();
            // A batch may have been refused memory.
            const bool left = std::ranges::any_of(
              accepted(), [](const auto& state) {
                  return state && state->last() >= state->first();
              });
            if (!down() && !failed() && (!left || ++rounds == 3)) break;
            if (!go_on()) return;
        }
        rest();
        check(true);
        close();
        forget_calls();
        note_changes(false);
        ++report_.lives;
    }

    [[nodiscard]] std::uint64_t writes_asked() const {
        return with_.submitted(simulation::fake_submission_kind::write);
    }
    // Follows what is being written.
    void watch() {
        for (std::uint32_t file = 0; file != file_count; ++file) {
            const auto path = shard_->path(file);
            device_files_.push_back(with_.object_of(path));
            asked_.push_back(with_.occurrences(
              runtime::builtin_fault_point::file_write, path));
        }
        fake_file_test_access::observe_steps(
          with_.files,
          [this](const simulation::fake_device_step& seen) noexcept {
              using kind = simulation::fake_device_step::kind;
              const auto at = std::ranges::find(device_files_, seen.file);
              if (at == device_files_.end()) return;
              const auto file = static_cast<std::uint32_t>(
                at - device_files_.begin());
              if (seen.what == kind::write_asked) {
                  report_.writes.push_back(
                    {device_files_[file].value(), ++asked_[file]});
                  writing_.push_back(
                    {file,
                     seen.position,
                     {seen.data.data(), seen.data.size()}});
              } else if (seen.what == kind::write_ended)
                  writing_.erase(
                    std::ranges::find_if(writing_, [&](const auto& one) {
                        return one.file == file && one.at == seen.position;
                    }));
          });
    }
    // What a dead process was writing, readable and not durable: every write,
    // or only some.
    void leave_readable() {
        fake_file_test_access::observe_steps(with_.files, {});
        for (const auto& one : std::exchange(writing_, {})) {
            if (place() % 4 == 0) continue;
            with_.lay_readable(shard_->path(one.file), one.at, one.data);
        }
    }
    void lose_power() {
        with_.drive.supply->down = true;
        must(with_.drive.drive.lifecycle(with_.files.crash()).get());
    }

    // Leaves the first file with as many blocks as the history says.
    void fill() {
        const auto left = history_.header.left;
        if (left == 0) return;
        constexpr auto records = file_bytes / unit - journal_footers;
        for (;;) {
            const auto used = 1
                              + shard_->log->statistics().written_bytes / unit;
            if (used + left >= records) return;
            // Whole blocks, less what a record says of itself.
            const auto blocks = std::min<std::uint64_t>(
              records - left - used, 7);
            append(
              {0},
              false,
              {journal_call::append, 0, 0, 0},
              blocks * unit - 1000);
            settle_writes();
            if (failed()) return;
        }
    }
    // One batch and what it does to the groups once it is accepted.
    struct call final {
        explicit call(journal_durability durability)
          : staged(durability)
          , hurried(durability == journal_durability::now) {}
        staged_batch staged;
        bool hurried;
        bool proposed{false}, accepted{false};
        // It goes on from what its group has made durable, so it may be refused
        // while something of the group's is not.
        bool on_durable{false}, late{false};
        std::vector<
          std::pair<std::uint32_t, std::function<group_ptr(group_ptr)>>>
          changes;
        std::optional<seastar::future<runtime::result<void>>> taken, reported;
        history_run* run{nullptr};

        // Its changes, by their places in journal_change::kinds.
        [[nodiscard]] std::string text() const {
            std::string all = proposed ? "proposed" : "written";
            for (const auto& change : staged.batch.changes()) {
                all += " " + std::to_string(change.what.index()) + "@"
                       + std::to_string(change.group->id().number);
                if (
                  const auto* of = std::get_if<appended_entries>(&change.what))
                    all
                      += " from "
                         + (of->first ? std::to_string(of->first->value()) : std::string{"the end"})
                         + " x" + std::to_string(of->entries.size()) + " term "
                         + std::to_string(of->entries.back().term.value());
            }
            return all;
        }
        [[nodiscard]] bool on(std::uint32_t group) const {
            return std::ranges::any_of(
              changes, [group](const auto& one) { return one.first == group; });
        }
    };

    [[nodiscard]] const groups& accepted() const { return states_.back(); }
    [[nodiscard]] const groups& answered() const { return states_[answered_]; }

    void forget_calls() noexcept {
        calls_.clear();
        taken_.clear();
        in_order_ = 0;
    }

    struct flipped final {
        std::uint32_t file;
        std::uint64_t at;
    };
    // A file's bytes as they read.
    [[nodiscard]] std::string visible(std::uint32_t file) const {
        return with_.visible(shard_->path(file));
    }
    void flip(const flipped& one) {
        journal_simulation::flip(with_, shard_->path(one.file), one.at);
    }
    // Runs a check that asks the journal, which ends as the life does when the
    // device goes under it.
    template<typename Check>
    void while_up(Check what) {
        try {
            what();
        } catch (const broken&) {
            if (!down() && !failed()) throw;
        } catch (const std::runtime_error&) {
            if (!down() && !failed()) throw;
        }
    }

    // The device ------------------------------------------------------------
    void arm() {
        const auto at = life_ < cuts_.at.size() ? cuts_.at[life_]
                                                : std::nullopt;
        with_.drive.supply->cut = at ? std::optional{started_at_ + *at}
                                     : std::nullopt;
    }
    [[nodiscard]] bool down() const { return with_.drive.supply->down; }
    // Runs what the journal does, in which one allocation of the history may
    // fail.
    template<typename Work>
    auto on_journal(Work what) {
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
        auto& injector = seastar::memory::local_failure_injector();
        const auto before = injector.alloc_count();
        if (cuts_.allocation && *cuts_.allocation >= report_.allocations)
            injector.fail_after(*cuts_.allocation - report_.allocations);
        auto ended = seastar::defer([this, &injector, before]() noexcept {
            injector.cancel();
            report_.allocations += injector.alloc_count() - before;
        });
#endif
        return what();
    }
    bool step() {
        if (down() || !on_journal([this] { return with_.drive.step().get(); }))
            return false;
        look();
        return !down();
    }
    // Takes the reports that came, which come in the order of acceptance.
    void look() {
        note_accepted();
        for (auto& one : calls_) {
            if (!one->taken || !one->taken->available() || one->accepted)
                continue;
            const auto taken = one->taken->get();
            one->taken.reset();
            if (taken) throw broken{"refused", "a call was taken untold"};
            if (down() || failed()) continue;
            const auto code = taken.error().code();
            if (code == errc::resource_exhausted && cuts_.allocation) {
                one->reported.reset();
                continue;
            }
            if (code != errc::invalid_argument || !one->late)
                throw broken{
                  "refused",
                  "a call: " + taken.error().render() + ", " + one->text()};
            one->reported.reset();
        }
        std::erase_if(calls_, [](const auto& one) {
            return !one->accepted && !one->taken;
        });
        const auto before = answered_;
        if (const auto why = take_reports(); why && !down() && !failed())
            throw broken{"refused", "a report: " + why->render()};
        // What was durable when a write was issued is certified by it, and by a
        // footer everything that was answered.
        const auto footers = shard_->log->statistics().certified;
        if (std::exchange(footers_, footers) != footers)
            certified(answered_);
        else if (answered_ != before)
            certified(before);
    }
    void certified(std::size_t states) {
        states_.erase(
          states_.begin(),
          states_.begin() + static_cast<std::ptrdiff_t>(states));
        answered_ -= states;
    }
    // Those of the oldest accepted calls, until one is not there or fails.
    std::optional<runtime::operation_error> take_reports() {
        note_accepted();
        while (!calls_.empty() && calls_.front()->accepted
               && calls_.front()->reported
               && calls_.front()->reported->available()) {
            const auto told = calls_.front()->reported->get();
            if (!told) {
                calls_.front()->reported.reset();
                return told.error();
            }
            ++answered_;
            calls_.pop_front();
            --in_order_;
        }
        return std::nullopt;
    }
    [[nodiscard]] bool failed() const {
        return shard_->log && shard_->log->failure().failed();
    }

    // The calls -------------------------------------------------------------
    // Runs in whichever task accepts the batch; the model follows in ours.
    static void on_accepted(journal_batch&, void* self) noexcept {
        auto& of = *static_cast<call*>(self);
        of.accepted = true;
        of.run->taken_.push_back(&of);
    }
    void note_accepted() {
        for (auto* of : taken_) {
            auto next = accepted();
            for (const auto& [group, change] : of->changes) {
                next[group] = change(next[group]);
                ever_[group].push_back(next[group]);
            }
            states_.push_back(std::move(next));
            ++report_.batches;
            // Behind those accepted before it, before those that still wait.
            const auto own = std::ranges::find_if(
              calls_, [of](const auto& one) { return one.get() == of; });
            auto held = std::move(*own);
            calls_.erase(own);
            calls_.insert(
              calls_.begin() + static_cast<std::ptrdiff_t>(in_order_),
              std::move(held));
            ++in_order_;
        }
        taken_.clear();
    }
    void send(
      std::unique_ptr<call> made,
      std::optional<journal_lane> lane = std::nullopt) {
        // A look takes one away that was refused, or answered already.
        const std::shared_ptr<call> held{std::move(made)};
        auto& of = *held;
        of.run = this;
        of.staged.batch.on_accept(&on_accepted, &of);
        of.reported.emplace(of.staged.batch.reported());
        for (const auto& one : calls_)
            for (const auto& [group, change] : of.changes)
                of.late = of.late || (of.on_durable && one->on(group));
        calls_.push_back(held);
        of.proposed = lane.has_value();
        of.taken.emplace(on_journal([&] {
            auto taken = lane ? shard_->log->propose(of.staged.batch, *lane)
                              : shard_->log->write(of.staged.batch);
            settle_reactor();
            return taken;
        }));
        settle_tasks();
        if (lane == journal_lane::ordinary) {
            if (of.accepted) others_took_room_ = false;
            return;
        }
        // Ordinary proposals leave room for one that frees space.
        if (
          !std::exchange(others_took_room_, true)
          && lane == journal_lane::freeing && !of.accepted && !down()
          && !failed() && of.taken && !of.taken->available())
            throw broken{"room", "a freeing proposal waits for ordinary ones"};
    }
    void settle_tasks() {
        settle_reactor();
        look();
    }
    static void settle_reactor() { journal_simulation::settle(); }

    // Whether a call may be made that goes on from what the group holds: one
    // that was called and not accepted changes that.
    [[nodiscard]] bool busy(std::uint32_t group, bool proposals = true) const {
        return std::ranges::any_of(calls_, [&](const auto& one) {
            return !one->accepted && one->on(group)
                   && (proposals || !one->proposed);
        });
    }
    [[nodiscard]] group_log_ptr handle(std::uint32_t group) const {
        return must(shard_->log->group(id_of(group)));
    }
    template<typename Change>
    static std::function<group_ptr(group_ptr)> changed(Change change) {
        return [change = std::move(change)](const group_ptr& was) {
            auto next = std::make_shared<log_model>(*was);
            change(*next);
            return group_ptr{std::move(next)};
        };
    }

    void make(const journal_call_of& of) {
        const auto group = of.a % group_count;
        switch (of.call) {
        case journal_call::append:
            return append({group}, false, of);
        case journal_call::pair:
            return append({group, (group + 1) % group_count}, false, of);
        case journal_call::overwrite:
            return append({group}, true, of);
        case journal_call::vote:
            return vote(group, of);
        case journal_call::snapshot:
            return snapshot(group, of.b);
        case journal_call::compact:
            return compact(group, of.b, (of.c & 4U) != 0);
        case journal_call::install:
            return install(group, of.b);
        case journal_call::clean:
            return clean(group);
        case journal_call::carry:
            return carry(group);
        case journal_call::read:
            return read(group, of);
        case journal_call::settle:
            return settle();
        case journal_call::advance:
            for (unsigned i = 0; i != of.a % 8U + 1 && step(); ++i) {
            }
            return;
        case journal_call::restart:
            return restart();
        case journal_call::crash:
            with_.drive.supply->cut = device_changes(with_.files) + of.a % 16U;
            return;
        }
    }

    // Room for a group's own batch, which waits for none.
    [[nodiscard]] bool roomy() {
        if (shard_->log->files_free() < 2) reclaim(false);
        return !down() && !failed() && shard_->log->files_free() >= 1;
    }

    void append(
      const std::vector<std::uint32_t>& to,
      bool over,
      const journal_call_of& of,
      std::size_t bytes = 0) {
        if (std::ranges::any_of(to, [this](auto g) { return busy(g); })) return;
        const bool fresh = std::ranges::any_of(
          to, [this](auto g) { return !accepted()[g]; });
        const bool newer = over || (of.c & 4U) != 0;
        std::optional<journal_lane> lane;
        if (!fresh && !newer && (of.c & 48U) != 0)
            lane = (of.c & 32U) != 0 ? journal_lane::freeing
                                     : journal_lane::ordinary;
        if (!lane && !roomy()) return;
        constexpr std::array<std::size_t, 4> sizes{40, 2900, 12'000, 28'000};
        auto made = std::make_unique<call>(journal_durability::now);
        for (const auto group : to) {
            const auto held = handle(group);
            const auto& now = accepted()[group];
            hard_state state;
            std::uint64_t first = 1;
            // A replica that comes while the one before it leaves.
            if (!now) made->on_durable = true;
            const bool states = !now || newer;
            if (!now) {
                const auto self = voter(++replicas_);
                state = {log_term{1}, self, log_index{}, self.replica};
            } else {
                state = *now->state();
                first = now->last() + 1;
            }
            if (over) {
                const auto low = std::max(
                  {now ? now->first() : 1,
                   state.commit.value() + 1,
                   snapshot_end(now) + 1});
                if (!now || low > now->last()) return;
                first = low + of.b % (now->last() - low + 1);
            }
            if (now && newer) {
                state.term = log_term{state.term.value() + 1};
                state.vote.reset();
            }
            if (states) made->staged.batch.put_hard_state(held, state);
            const auto term = state.term.value();
            std::vector<stated_entry> entries;
            // A log begins with a configuration, one written over from its
            // first entry on too.
            if (
              !now || (of.c & 8U) != 0
              || (!lane && !now->configuration_at(first - 1)))
                entries.push_back(configured(
                  term,
                  voters({static_cast<std::uint8_t>(1 + ++seed_ % 200)})));
            const auto count = to.size() == 1 ? of.b % 4U + 1 : of.b % 2U + 1;
            while (entries.size() < count)
                entries.push_back(command(
                  term, ++seed_, bytes != 0 ? bytes : sizes[of.c % 4U]));
            // The configuration may come behind the others.
            if (now && now->configuration_at(first - 1) && (of.b & 16U) != 0)
                std::ranges::rotate(entries, entries.begin() + 1);
            made->staged.append(
              held,
              lane ? std::nullopt : std::optional{log_index{first}},
              entries);
            const bool proposed = lane.has_value();
            made->changes.emplace_back(
              group, [=, id = id_of(group)](const group_ptr& was) -> group_ptr {
                  auto next = was ? std::make_shared<log_model>(*was)
                                  : std::make_shared<log_model>(id);
                  if (states) next->put(state);
                  next->append(proposed ? next->last() + 1 : first, entries);
                  return next;
              });
        }
        send(std::move(made), lane);
    }

    void vote(std::uint32_t group, const journal_call_of& of) {
        if (!accepted()[group] || busy(group) || !roomy()) return;
        const auto& now = *accepted()[group];
        auto state = *now.state();
        const auto commit = state.commit.value();
        const bool later = of.b % 3U == 2;
        if (later) {
            state.commit = log_index{
              commit + of.b / 3U % (now.last() - commit + 1)};
        } else {
            // A vote may come in a term that is known already.
            const bool known = of.b >= 128 && !state.vote;
            if (!known) {
                state.term = log_term{state.term.value() + 1 + of.b / 3U % 2U};
                state.vote.reset();
            }
            if (known || of.b % 3U == 1) state.vote = voter(++seed_ % 200 + 1);
        }
        auto made = std::make_unique<call>(
          later && (of.c & 4U) != 0 ? journal_durability::with_next_write
                                    : journal_durability::now);
        made->staged.batch.put_hard_state(handle(group), state);
        made->changes.emplace_back(
          group, changed([state](log_model& of) { of.put(state); }));
        send(std::move(made));
    }

    // A hard state that says what the group's says already.
    void state_again() {
        for (std::uint32_t group = 0; group != group_count; ++group) {
            const auto& now = accepted()[group];
            if (!now || busy(group)) continue;
            if (!roomy()) return;
            const auto state = *now->state();
            auto made = std::make_unique<call>(journal_durability::now);
            made->staged.batch.put_hard_state(handle(group), state);
            made->changes.emplace_back(
              group, changed([state](log_model& of) { of.put(state); }));
            return send(std::move(made));
        }
        throw broken{"hang", "a batch that no other write takes"};
    }

    static std::uint64_t snapshot_end(const group_ptr& of) {
        return of && of->snapshot()
                 ? of->snapshot()->snapshot.last_index.value()
                 : 0;
    }
    // The last entry that is durable and that nothing accepted replaces.
    [[nodiscard]] std::uint64_t kept(std::uint32_t group) const {
        const auto& was = answered()[group];
        const auto& now = accepted()[group];
        if (!was || !now || was->state()->replica != now->state()->replica)
            return 0;
        auto at = std::min(was->last(), now->last());
        const auto low = std::max(was->first(), now->first());
        while (at >= low && was->chain(at) != now->chain(at))
            --at;
        return at >= low ? at : 0;
    }
    void mark(call& into, std::uint32_t group, std::uint64_t index) {
        const auto marker = accepted()[group]->taken(index);
        into.staged.mark(handle(group), marker);
        into.changes.emplace_back(
          group, changed([marker](log_model& of) { of.mark(marker); }));
    }
    void compact(call& into, std::uint32_t group, std::uint64_t index) {
        into.staged.batch.compact(handle(group), log_index{index});
        into.changes.emplace_back(
          group, changed([index](log_model& of) { of.compact(index); }));
    }
    void snapshot(std::uint32_t group, std::uint8_t pick) {
        if (!accepted()[group] || busy(group, false) || !roomy()) return;
        const auto low = snapshot_end(accepted()[group]) + 1;
        const auto high = kept(group);
        if (low > high) return;
        auto made = std::make_unique<call>(journal_durability::now);
        mark(
          *made,
          group,
          pick >= 0xf0
            ? high - std::min<std::uint64_t>(high - low, 0xffU - pick)
            : low + pick % (high - low + 1));
        made->on_durable = true;
        send(std::move(made));
    }
    void compact(std::uint32_t group, std::uint8_t below, bool unhurried) {
        const auto& now = accepted()[group];
        if (!now || busy(group, false) || snapshot_end(now) < now->first())
            return;
        if (!roomy()) return;
        auto made = std::make_unique<call>(
          unhurried ? journal_durability::with_next_write
                    : journal_durability::now);
        // Entries that a snapshot holds may stay, from where a record ends:
        // elsewhere the log cannot tell its chain.
        const auto most = snapshot_end(now);
        const auto index = most - below % (most - now->first() + 1);
        made->late = index != most;
        compact(*made, group, index);
        made->on_durable = true;
        send(std::move(made));
    }
    void install(std::uint32_t group, std::uint8_t pick) {
        const auto& now = accepted()[group];
        if (!now || busy(group) || !roomy()) return;
        // Never below the commit: what is committed a log does not give up.
        const auto low = std::max(
          {snapshot_end(now) + 1, now->first(), now->state()->commit.value()});
        const auto last = now->last();
        auto index = last + 1 + pick / 3U % 3U;
        if (pick % 3U == 1 && last >= low) index = last;
        if (pick % 3U == 0 && last > low)
            index = low + pick / 3U % (last - low);
        codec::content_digest digest{};
        digest.fill(static_cast<unsigned char>(++seed_));
        snapshot_marker marker{
          id_of(group),
          snapshot_marker_kind::installed,
          reference(index, now->state()->term.value()),
          entry_chain{digest},
          voters({static_cast<std::uint8_t>(1 + seed_ % 200)})};
        // One of the log it comes to, which goes on past it.
        if (pick >= 128 && index <= last) {
            marker = now->taken(index);
            marker.kind = snapshot_marker_kind::installed;
        }
        auto made = std::make_unique<call>(journal_durability::now);
        made->staged.mark(handle(group), marker);
        made->changes.emplace_back(
          group, changed([marker](log_model& of) { of.mark(marker); }));
        made->on_durable = true;
        send(std::move(made));
    }
    void clean(std::uint32_t group) {
        if (!accepted()[group] || busy(group) || !roomy()) return;
        auto made = std::make_unique<call>(journal_durability::now);
        made->staged.batch.clean(handle(group));
        made->changes.emplace_back(
          group, [](const group_ptr&) { return group_ptr{}; });
        send(std::move(made));
    }
    void carry(std::uint32_t group) {
        const auto& now = accepted()[group];
        if (!now || busy(group) || now->last() < now->first()) return;
        const auto entries = now->entries();
        std::uint64_t bytes = 0;
        for (const auto& entry : entries)
            bytes += entry.data.size() + 64;
        if (bytes > batch_bytes || !roomy()) return;
        auto made = std::make_unique<call>(journal_durability::now);
        made->staged.carry(handle(group), log_index{now->first()}, entries);
        // Of what is durable: it is refused behind anything that is not.
        made->on_durable = true;
        made->changes.emplace_back(group, changed([](log_model&) {}));
        send(std::move(made));
    }

    void read(std::uint32_t group, const journal_call_of& of) {
        const auto was = answered()[group];
        if (!was || was->last() < was->first()) return;
        // From two before its first entry to two past its last one.
        const auto low = was->first() < 3 ? 1 : was->first() - 2;
        const auto first = low + of.b % (was->last() + 3 - low);
        const auto end = first + 1 + of.c % 8U;
        std::vector<group_ptr> during{was};
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        const auto most = std::uint64_t{1} << (of.c / 8U % 17U);
        auto reading = shard_->log->entries(
          handle(group),
          log_index{first},
          log_index{end},
          byte_count{most},
          *shard_->reads,
          work);
        settle_reactor();
        while (!reading.available()) {
            if (!with_.drive.step().get() && !reading.available())
                throw broken{"differs", "a read that never ends"};
            look();
            if (answered()[group] != during.back())
                during.push_back(answered()[group]);
        }
        const auto held = reading.get();
        if (down() || failed()) return;
        if (!held) throw broken{"differs", "a read: " + held.error().render()};
        const auto fits = [&](const group_ptr& state) {
            if (!state) return held->end == journal_read_end::replaced;
            switch (held->end) {
            case journal_read_end::compacted:
                return first < state->first();
            case journal_read_end::unavailable:
                return end > state->last() + 1;
            case journal_read_end::replaced:
                return during.size() > 1;
            case journal_read_end::read:
                break;
            }
            if (first < state->first() || held->entries.empty()) return false;
            auto at = first;
            std::uint64_t taken = 0;
            for (const auto& entry : held->entries) {
                if (at > state->last()) return false;
                const stated_entry one{
                  entry.term.value(), entry.kind, text_of(entry.data)};
                if (one != state->entry(at++)) return false;
                taken += journal_entry_head_bytes + one.data.size();
            }
            // Short of its end only where one more would be too much.
            return at >= end || at > state->last()
                   || taken + journal_entry_head_bytes
                          + state->entry(at).data.size()
                        > most;
        };
        if (std::ranges::none_of(during, fits))
            throw broken{
              "differs",
              "a read of " + std::to_string(first) + " to "
                + std::to_string(end) + " of group " + std::to_string(group)
                + " ended " + std::to_string(static_cast<int>(held->end))};
    }

    // Snapshots every group to its last durable entry, so that files are given
    // back: what reclamation does, in one step.
    void reclaim(bool whole) {
        settle_writes();
        for (std::uint32_t group = 0; group != group_count; ++group) {
            if (down() || failed()) return;
            const auto& now = accepted()[group];
            if (!now || busy(group, false)) continue;
            auto made = std::make_unique<call>(journal_durability::now);
            const auto last = kept(group);
            const auto held = snapshot_end(now);
            if (last > held) {
                mark(*made, group, last);
                compact(*made, group, last);
            } else if (held >= now->first()) {
                compact(*made, group, held);
            } else {
                continue;
            }
            send(std::move(made));
        }
        settle_writes();
        while ((whole || shard_->log->files_free() < 2) && step()) {
        }
    }
    // Until every batch that is made durable for its own sake is.
    void settle_writes() {
        const auto open = [this] {
            return std::ranges::any_of(calls_, [](const auto& one) {
                return one->hurried && (one->accepted || !one->proposed);
            });
        };
        while (open())
            if (!step()) {
                if (down() || failed()) return;
                throw broken{"hang", "a batch that is never reported"};
            }
    }
    void settle() {
        for (unsigned round = 0;; ++round) {
            settle_writes();
            while (step()) {
            }
            if (down() || failed() || calls_.empty()) return;
            if (round == 4) throw broken{"hang", "a call that never ends"};
            // Proposals that wait for room get it from a compaction, and what
            // waits for another write is given one.
            if (std::ranges::any_of(calls_, [](const auto& one) {
                    return !one->accepted;
                }))
                reclaim(false);
            else
                state_again();
        }
    }

    // Lives -----------------------------------------------------------------
    // Closes the journal; what it accepted is written and told. What waited is
    // refused.
    void close() {
        const auto closed = shard_->close();
        if (down()) return;
        const bool sound = closed.has_value() && !failed();
        if (sound) {
            std::erase_if(
              calls_, [](const auto& one) { return !one->accepted; });
            look();
            if (!calls_.empty())
                throw broken{"differs", "a close that told not all"};
        }
        count_files();
    }
    void count_files() {
        report_.files_begun += shard_->log->statistics().cuts;
    }
    void restart() {
        close();
        if (down() || failed()) return;
        forget_calls();
        shard_->end();
        after_crash_ = false;
        restarted_ = true;
    }
    // Starts again where a life ended. False when a start refused, as it may.
    bool go_on() {
        if (!down() && !failed() && !std::exchange(restarted_, false))
            return true;
        for (;;) {
            if (shard_->log) {
                if (failed()) ++report_.failures;
                static_cast<void>(shard_->close());
                count_files();
                if (failed_at_ && !down() && *failed_at_ != writes_asked())
                    throw broken{"differs", "a write after a failure"};
                // Some may have come while it ended.
                static_cast<void>(take_reports());
                forget_calls();
            }
            shard_->end();
            const bool crashed = down();
            if (crashed)
                report_.torn += std::exchange(with_.drive.supply->torn, 0);
            note_changes(crashed);
            with_.drive.supply->cut.reset();
            if (crashed) {
                with_.drive.supply->down = false;
                with_.files.power_on();
                after_crash_ = true;
                if (++crashes_ == 1 && cuts_.dead) leave_readable();
            }
            ++report_.lives;
            ++life_;
            if (!judge()) return false;
            started_at_ = device_changes(with_.files);
            arm();
            const auto started = shard_->start();
            if (down()) continue;
            if (!started) {
                // The write that was to fail was the start's.
                if (history_.header.failing == 0 && !cuts_.failing)
                    throw broken{
                      "refused", "a start: " + started.error().render()};
                continue;
            }
            // No two lives have a number.
            const auto number = shard_->log->start_number();
            if (
              history_.header.kept()
              && std::exchange(served_number_, number) >= number)
                throw broken{"lost", "a start's number"};
            while_up([this] { found(); });
            if (down() || failed()) continue;
            after_crash_ = false;
            if (crashes_ != 0 && cuts_.again && !std::exchange(again_, true)) {
                lose_power();
                continue;
            }
            return true;
        }
    }
    void note_changes(bool crashed) {
        if (life_ >= journal_cut_lives) return;
        report_.changes[life_] = device_changes(with_.files) - started_at_;
        report_.reached[life_] = crashed && cuts_.at[life_].has_value();
    }

    [[nodiscard]] std::uint64_t place() {
        places_ = places_ * 6364136223846793005ULL + 1442695040888963407ULL;
        return places_ >> 33U;
    }
    std::vector<flipped> damaged() {
        std::vector<flipped> flips;
        // Those that hold something.
        std::vector<flipped> held;
        for (std::uint32_t file = 0; file != file_count; ++file) {
            const auto text = visible(file);
            for (std::uint64_t at = 0; at != file_bytes; at += unit)
                if (
                  const auto first = text.find_first_not_of('\0', at);
                  first < at + unit)
                    held.push_back({file, first});
        }
        // A file's first block, its footers and the last ones before a gap.
        const auto all = held;
        const auto others = std::ranges::stable_partition(
          held, [&all](const flipped& one) {
              const auto block = one.at / unit;
              return block == 0 || block >= file_bytes / unit - journal_footers
                     || std::ranges::none_of(all, [&](const flipped& next) {
                            return next.file == one.file
                                   && next.at / unit == block + 1;
                        });
          });
        const auto telling = held.size() - others.size();
        const bool first_time = report_.held == 0;
        if (first_time) {
            report_.held = held.size();
            report_.telling = telling;
        }
        if (cuts_.struck) {
            if (first_time) flips.push_back(held[*cuts_.struck % held.size()]);
        } else {
            for (unsigned i = 0; i != history_.header.damaged; ++i) {
                const auto among = place() % 2 == 0 ? telling : held.size();
                flips.push_back(held[place() % among]);
            }
        }
        // Not only what a block begins with: a record's body may be damaged
        // where its head holds.
        for (auto& one : flips)
            if (place() % 2 == 0) one.at += place() % (unit - one.at % unit);
        for (const auto& one : flips)
            flip(one);
        return flips;
    }
    // Reads what is there, with blocks damaged where the history says so, and
    // says whether a start may go on. A start that refuses damage serves once
    // the damage is undone.
    bool judge() {
        const bool strikes
          = after_crash_
            && (cuts_.struck ? again_ == cuts_.again : history_.header.damaged != 0);
        flips_ = strikes ? damaged() : std::vector<flipped>{};
        damaged_ = !flips_.empty();
        auto told = verdict();
        if (told.verdict == journal_verdict::sound) return true;
        if (!damaged_ && history_.header.kept())
            throw broken{"refused", "a start: " + rendered(told)};
        ++report_.damage_refused;
        for (const auto& one : flips_)
            flip(one);
        damaged_ = false;
        told = verdict();
        if (told.verdict == journal_verdict::sound) return true;
        if (
          history_.header.forgets
          || history_.header.survival == journal_survival::crumbs)
            return false;
        throw broken{
          "refused", "a start with nothing damaged: " + rendered(told)};
    }
    journal_report verdict() {
        const auto before = device_changes(with_.files);
        auto read = shard_->read();
        if (!read) throw broken{"refused", "a read: " + read.error().render()};
        auto told = (*read)->report();
        shard_->done((*read)->close());
        (*read)->release();
        if (device_changes(with_.files) != before)
            throw broken{"differs", "a start's read changed the device"};
        return told;
    }

    // What the start found is what the groups were after some batch: the
    // answered ones are among those before it, or the certified ones where a
    // block was damaged. Of a device that broke its word, each group is what it
    // was at some time.
    void found() {
        const auto is = [this](std::uint32_t group, const group_ptr& state) {
            const auto held = handle(group);
            if (!held->state() || !state) return !held->state() && !state;
            return difference(*shard_, held, *state, false).empty();
        };
        std::optional<groups> now;
        if (history_.header.kept()) {
            // What a start found is proven by the footers it wrote.
            const auto least = damaged_ && !again_ ? 0 : answered_;
            for (auto at = states_.size(); at-- > least && !now;) {
                bool all = true;
                for (std::uint32_t group = 0; group != group_count; ++group)
                    all = all && is(group, states_[at][group]);
                if (all) {
                    now = states_[at];
                    if (at < answered_ && !in_the_way())
                        throw broken{
                          "lost", "with nothing damaged there: " + lost(is)};
                }
            }
            if (!now) throw broken{"lost", lost(is)};
        } else {
            now.emplace();
            for (std::uint32_t group = 0; group != group_count; ++group) {
                const auto& ever = ever_[group];
                const auto at = std::find_if(
                  ever.rbegin(), ever.rend(), [&](const auto& state) {
                      return is(group, state);
                  });
                if (at == ever.rend())
                    throw broken{
                      "lost",
                      "group " + std::to_string(group)
                        + " is what it never was"};
                (*now)[group] = *at;
            }
        }
        // What an earlier start served with is there still, and is told again.
        const auto before = std::exchange(served_with_, shard_->report.damage);
        const bool told_before = std::ranges::all_of(
          shard_->report.damage, [&before](const auto& one) {
              return std::ranges::contains(before, one);
          });
        if (!damaged_ && history_.header.kept() && !told_before)
            throw broken{
              "differs",
              "damage told of a sound journal: " + rendered(shard_->report)};
        states_.clear();
        states_.push_back(std::move(*now));
        answered_ = footers_ = 0;
        check(true);
        if (damaged_ || !history_.header.kept()) return;
        for (std::uint32_t file = 0; file != file_count; ++file)
            if (
              shard_->starts_free(file)
              && visible(file).find_first_not_of('\0') != std::string::npos)
                throw broken{"differs", "a free file is not zeros"};
    }
    [[nodiscard]] bool in_the_way() const {
        return std::ranges::any_of(flips_, [this](const flipped& one) {
            return takes_the_end(shard_->report, one.file, one.at);
        });
    }
    template<typename Is>
    std::string lost(Is is) {
        std::string about = "after " + std::to_string(states_.size() - 1)
                            + " batches, " + std::to_string(answered_)
                            + " answered:";
        for (std::uint32_t group = 0; group != group_count; ++group) {
            about += " group " + std::to_string(group) + " as after";
            for (std::size_t at = 0; at != states_.size(); ++at)
                if (is(group, states_[at][group]))
                    about += " " + std::to_string(at);
        }
        return about + "; " + rendered(shard_->report);
    }

    // Every group against its model, entries read back with `whole`.
    void check(bool whole) {
        if (whole) look();
        if (down() || failed()) return;
        for (std::uint32_t group = 0; group != group_count; ++group) {
            const auto& state = answered()[group];
            const auto held = handle(group);
            const bool changing = std::ranges::any_of(
              calls_, [group](const auto& one) { return one->on(group); });
            std::string differs;
            if (held->state().has_value() != (state != nullptr))
                differs = "being there";
            else if (state && !changing)
                differs = difference(*shard_, held, *state, whole);
            else if (state && held->last_index().value() != state->last())
                differs = "last index";
            else if (state && held->state() != state->state())
                differs = "hard state";
            if (down() || failed()) return;
            if (!differs.empty())
                throw broken{
                  "differs",
                  "group " + std::to_string(group) + " in its " + differs};
        }
        const auto listed = shard_->log->groups();
        const auto there = std::ranges::count_if(
          answered(), [](const auto& state) { return state != nullptr; });
        if (static_cast<std::ptrdiff_t>(listed.size()) != there)
            throw broken{"differs", "the groups listed"};
    }
    void rest() {
        std::uint64_t floor = 0;
        for (const auto& state : answered()) {
            if (!state) continue;
            if (state->last() >= state->first())
                throw broken{
                  "room",
                  "entries from " + std::to_string(state->first()) + " to "
                    + std::to_string(state->last()) + " past a snapshot at "
                    + std::to_string(snapshot_end(state)) + ", "
                    + std::to_string(calls_.size()) + " calls open"};
            if (state->snapshot())
                floor += configuration_place_charge(
                           state->snapshot()->configuration)
                           .value();
        }
        if (shard_->log->files_in_use() != 1)
            throw broken{
              "room",
              std::to_string(shard_->log->files_in_use())
                + " files are in use at rest"};
        for (std::uint32_t file = 0, held = 0; file != file_count; ++file)
            if (
              visible(file).find_first_not_of('\0') != std::string::npos
              && ++held > 1)
                throw broken{"room", "a file is free and not zeros at rest"};
        if (shard_->log->history_held().value() > floor)
            throw broken{
              "room",
              std::to_string(shard_->log->history_held().value())
                + " bytes of histories at rest, not " + std::to_string(floor)};
    }

    const simulated& with_;
    const journal_history& history_;
    const journal_cuts& cuts_;
    journal_history_report& report_;
    std::uint64_t places_;
    // Destroyed after the calls, whose batches give their units back to it.
    std::unique_ptr<fake_shard> shard_;
    // The accepted ones first, in their order.
    std::deque<std::shared_ptr<call>> calls_;
    std::size_t in_order_{0};
    // Accepted, and not yet in the model.
    std::vector<call*> taken_;
    // The groups after each batch accepted since the last one that a later
    // write or a footer certifies, and which of them is the last answered.
    std::deque<groups> states_;
    std::size_t answered_{0};
    // The certificates of this life.
    std::uint64_t footers_{0};
    // Every state each group had.
    std::array<std::vector<group_ptr>, group_count> ever_;
    std::uint8_t replicas_{9};
    std::uint64_t seed_{0};
    std::uint32_t life_{0};
    std::uint64_t started_at_{0};
    bool after_crash_{false}, damaged_{false}, restarted_{false};
    std::vector<flipped> flips_;
    // The damage that the last start told of and served with.
    std::vector<journal_damage> served_with_;
    std::uint32_t crashes_{0};
    bool again_{false};
    std::uint64_t served_number_{0};
    // The device's writes when the journal told of its failure.
    std::optional<std::uint64_t> failed_at_;
    struct in_flight final {
        std::uint32_t file;
        std::uint64_t at;
        std::string data;
    };
    std::vector<simulation::fake_object_id> device_files_;
    std::vector<std::uint64_t> asked_;
    std::vector<in_flight> writing_;
    // Whether anything but ordinary proposals took room since one was last
    // accepted, which leaves the others theirs.
    bool others_took_room_{false};
};

fixture::environment_options
environment(const journal_history_header& header, const journal_cuts& cuts) {
    fixture::environment_options options{
      .long_run = true, .seed = header.places};
    if (header.uneven)
        options.write_latency = {{}, runtime::monotonic_duration{1000}};
    switch (header.survival) {
    case journal_survival::none:
        break;
    case journal_survival::all:
        options.crash = fake_crash_policy{.data_percent = 100};
        break;
    case journal_survival::half:
        options.crash = fake_crash_policy{.data_percent = 50};
        break;
    case journal_survival::damaged:
        options.crash = fake_crash_policy{
          .data_percent = 50, .corrupt_percent = 100};
        break;
    case journal_survival::crumbs:
        options.crash = fake_crash_policy{
          .data_percent = 50, .granule_bytes = 64};
        break;
    }
    if (header.failing != 0 || cuts.failing) {
        using runtime::fault_action;
        using runtime::file_failure_detail;
        const auto [action, detail] =
          [&]() -> std::pair<fault_action, file_failure_detail> {
            switch (header.fault) {
            case journal_write_fault::device:
                break;
            case journal_write_fault::after_a_part:
                return {
                  fault_action::file_failure_after_prefix,
                  file_failure_detail::device_io};
            case journal_write_fault::after_the_whole:
                return {
                  fault_action::file_failure_after_effect,
                  file_failure_detail::device_io};
            case journal_write_fault::read_only:
                return {
                  fault_action::file_failure_before_effect,
                  file_failure_detail::read_only};
            case journal_write_fault::gone:
                return {
                  fault_action::file_failure_before_effect,
                  file_failure_detail::device_gone};
            case journal_write_fault::space:
                return {
                  fault_action::file_failure_before_effect,
                  file_failure_detail::no_space};
            }
            return {
              fault_action::file_failure_before_effect,
              file_failure_detail::device_io};
        }();
        options.faults.push_back(
          fixture::fault_at(
            1,
            runtime::builtin_fault_point::file_write,
            cuts.failing ? std::optional{runtime::fault_object_key::from_u64(
                             cuts.failing->object)}
                         : std::nullopt,
            // Behind the writes that make the first file: its zeros, and four
            // more until it is served.
            cuts.failing ? cuts.failing->nth
                         : header.failing + file_bytes / request_bytes + 4,
            action,
            detail));
    }
    return options;
}
} // namespace

journal_history_report
run_journal_history(const journal_history& history, const journal_cuts& cuts) {
    journal_history_report report;
    try {
        simulate(
          [&](const simulated& with) {
              history_run run{with, history, cuts, report};
              run.run();
          },
          environment(history.header, cuts))
          .get();
    } catch (const broken& what) {
        report.word = what.word();
        report.about = what.what();
    } catch (const scheduler_liveness_error& hung) {
        report.word = "hang";
        report.about = hung.what();
    } catch (const std::system_error& failure) {
        report.word = failure.code()
                          == make_error_code(errc::resource_exhausted)
                        ? "exhausted"
                        : "threw";
        report.about = failure.what();
    } catch (const std::exception& failure) {
        report.word = "threw";
        report.about = failure.what();
    }
    return report;
}

} // namespace kwaque::simulation::testing
