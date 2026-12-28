#include "src/base/error.h"
#include "src/base/units.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_format.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/log_model.h"
#include "src/runtime/file_position.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/journal_trace.h"

#include <seastar/testing/thread_test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

// Runs of the journal written down as steps of its model. The checked-in ones
// are what the code still does; that the model allows them is checked with the
// model (tools/run_tlc.py), which needs none of this code.
namespace {
using namespace kwaque;
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;

journal_config traced_config() {
    auto config = small_journal();
    config.groups = journal_trace::groups;
    config.files = 4;
    config.file_bytes = byte_count{512_KiB};
    config.cohort_bytes = byte_count{128_KiB};
    return config;
}

class traced_run final {
public:
    traced_run(
      const simulated& with,
      std::uint64_t seed,
      bool may_die,
      unsigned most_crashes)
      : with_(with)
      , shard_(with.journal(traced_config(), {.free_files = 3, .rests = true}))
      , trace_(with, *shard_)
      , numbers_(seed)
      , may_die_(may_die)
      , most_crashes_(most_crashes) {
        for (std::uint32_t group = 0; group != journal_trace::groups; ++group)
            models_.emplace_back(vnode(group));
        trace_.stopped();
        start();
    }

    std::string run(unsigned rounds) {
        try {
            offer_all(rounds);
        } catch (const refusal&) {
        }
        return trace_.module();
    }

private:
    // A start refused what it read. The run ends there.
    struct refusal final {};

    void offer_all(unsigned rounds) {
        for (unsigned round = 0; round != rounds; ++round) {
            const auto what = draw(16);
            if (what < 9)
                offer(1 + draw(7));
            else if (what == 9)
                replace();
            else if (what == 10)
                mark();
            else if (what == 11)
                settle();
            else if (what == 12)
                crash();
            else
                for (auto steps = draw(4); steps != 0 && step(); --steps) {
                }
            // Room for what comes: the groups' records, and two files free.
            if (shard_->log->files_free() < 3) reclaim();
        }
        settle();
        // The certificate of the last write may be what a crash was to come in.
        with_.drive.supply->cut.reset();
        must(shard_->close());
        pending_.clear();
        trace_.stopped();
        shard_->log.reset();
    }

    struct call final {
        staged_batch staged;
        const char* kind{"taken"};
        std::vector<std::uint32_t> groups;
        std::optional<std::uint64_t> index;
        std::uint64_t term{0};
        std::vector<stated_entry> entries;
        std::uint32_t batch{0};
        std::optional<seastar::future<runtime::result<void>>> taken, reported;
        traced_run* run{nullptr};
    };

    std::uint64_t draw(std::uint64_t below) { return numbers_.below(below); }
    [[nodiscard]] group_log_ptr handle(std::uint32_t group) const {
        return must(shard_->log->group(vnode(group)));
    }

    // The state of the group with the term last sent, which may not be durable
    // yet.
    [[nodiscard]] hard_state state_of(std::uint32_t group) const {
        auto state = *handle(group)->state();
        state.term = log_term{term_[group]};
        return state;
    }

    void start() {
        auto found = must(shard_->read());
        trace_.read(found->report());
        const auto verdict = found->report().verdict;
        shard_->done(found->close());
        found->release();
        // Nothing but damage makes a start refuse.
        BOOST_REQUIRE(verdict == journal_verdict::sound || damaged_);
        if (verdict != journal_verdict::sound) throw refusal{};
        if (crashes_ != 0 && draw(3) == 0) crash(8);
        const auto started = shard_->start();
        if (with_.drive.supply->down) return crashed();
        with_.drive.supply->cut.reset();
        must(started);
        last_.fill(0);
        opens_.fill(false);
        auto before = std::exchange(models_, {});
        for (std::uint32_t group = 0; group != journal_trace::groups; ++group)
            models_.emplace_back(vnode(group));
        for (const auto& group : shard_->log->groups()) {
            const auto of = group->id().number;
            // What a crash took of the log is no part of it.
            auto& model = models_[of] = std::move(before[of]);
            last_[of] = group->last_index().value();
            while (model.last() != group->last_index().value())
                model.append(model.last(), {});
            BOOST_REQUIRE(model.chain(model.last()) == group->last_chain());
            const auto was = group->state()->term.value();
            term_[of] = shard_->log->start_number() + (was > 100 ? 100 : 0);
            auto state = *group->state();
            state.term = log_term{term_[of]};
            group->open_with(state);
            opens_[of] = true;
        }
        damaged_ = false;
        trace_.serves(shard_->log->start_number(), shard_->log->groups());
    }

    // The bytes of a command that fills a block with the `states` hard states
    // before it.
    std::size_t filling(std::uint32_t group, unsigned states) {
        const journal_file_context at{
          .owner = with_.owner,
          .file = shard_->incarnation(),
          .alignment = shard_->config.alignment,
          .ring_size = shard_->config.ring_size};
        const auto least = journal_command_bytes_min.value();
        const auto one = command(term_[group], 1, least);
        const auto data = bytes_of(one.data);
        const std::array views{
          journal_entry_view{log_term{one.term}, one.kind, &data}};
        const runtime::file_position position{unit};
        auto used = journal_entries_bytes(views, at, position, false)->value()
                    - least;
        used += states
                * journal_record_bytes(
                    hard_state_record{vnode(group), *handle(group)->state()},
                    at,
                    position,
                    false)
                    ->value();
        return unit - used;
    }

    static void on_accepted(journal_batch&, void* self) noexcept {
        auto& of = *static_cast<call*>(self);
        auto& run = *of.run;
        std::vector<journal_trace::entry> entries;
        for (std::size_t i = 0; i != of.groups.size(); ++i) {
            const auto group = of.groups[i];
            entries.push_back(
              {group + 1,
               of.index ? *of.index : run.last_[group] + 1,
               of.term != 0 ? of.term : run.term_[group]});
            run.last_[group] = entries.back().index;
        }
        of.batch = run.trace_.accepted(of.kind, std::move(entries));
        run.accepted_.push_back(&of);
    }
    void follow() {
        for (auto* of : std::exchange(accepted_, {}))
            for (std::size_t i = 0; i != of->groups.size(); ++i) {
                auto& model = models_[of->groups[i]];
                model.append(
                  of->index ? *of->index : model.last() + 1, {of->entries[i]});
                trace_.chain(
                  of->batch, of->groups[i] + 1, model.chain(model.last()));
            }
        while (!pending_.empty() && pending_.front()->reported->available()) {
            auto& of = *pending_.front();
            if (!of.reported->get() || with_.drive.supply->down) return;
            trace_.answered(of.batch);
            pending_.pop_front();
        }
        trace_.follow();
    }
    bool step() {
        if (!with_.drive.step().get()) return false;
        if (with_.drive.supply->down) {
            crashed();
            return false;
        }
        follow();
        // While a file is left for the next one is when a crash leaves most.
        if (
          trace_.files_begun()
            != std::exchange(files_begun_, trace_.files_begun())
          && draw(2) == 0)
            crash();
        return true;
    }
    // Until every batch accepted is reported.
    void settle_accepted() {
        const auto lives = crashes_;
        while (lives == crashes_ && !pending_.empty()
               && pending_.front()->batch != 0 && step()) {
        }
    }
    void settle() {
        const auto lives = crashes_;
        while (!pending_.empty() && lives == crashes_)
            if (!step() && lives == crashes_) {
                BOOST_REQUIRE_MESSAGE(
                  false,
                  "a batch is never reported: "
                    << pending_.front()->kind << " " << pending_.front()->batch
                    << ", " << pending_.size() << " pending, "
                    << shard_->log->files_free() << " files free, "
                    << trace_.steps() << " steps, " << crashes_ << " crashes");
            }
        while (step()) {
        }
    }

    void send(std::unique_ptr<call> made, std::optional<journal_lane> lane) {
        auto& of = *made;
        of.run = this;
        of.staged.batch.on_accept(&on_accepted, &of);
        of.reported.emplace(of.staged.batch.reported());
        pending_.push_back(std::move(made));
        of.taken.emplace(
          lane ? shard_->log->propose(of.staged.batch, *lane)
               : shard_->log->write(of.staged.batch));
        journal_simulation::settle();
        // Nothing a traced run offers is refused.
        if (of.taken->available()) {
            const auto taken = of.taken->get();
            if (!taken)
                BOOST_FAIL(
                  of.kind << " is refused with code "
                          << static_cast<int>(taken.error().code()) << " after "
                          << trace_.steps() << " steps");
        }
        follow();
    }
    void append(
      const char* kind,
      std::vector<std::uint32_t> groups,
      std::optional<journal_lane> lane) {
        auto made = std::make_unique<call>();
        made->kind = kind;
        made->groups = std::move(groups);
        for (const auto group : made->groups) {
            const auto held = handle(group);
            // One that opens its group is written with the state it opens with.
            const unsigned states = std::exchange(opens_[group], false) ? 1 : 0;
            made->entries.push_back(
              command(term_[group], ++seed_, filling(group, states)));
            made->staged.append(held, std::nullopt, {made->entries.back()});
        }
        send(std::move(made), lane);
    }
    void offer(std::uint64_t count) {
        for (std::uint32_t group = 0; group != journal_trace::groups; ++group)
            if (!handle(group)->state()) return create(group);
        const auto lives = crashes_;
        for (; count != 0 && lives == crashes_; --count) {
            // The last two mostly rest, so that one entry of theirs is what
            // holds a file.
            std::vector<std::uint32_t> open;
            for (std::uint32_t group = 0; group != journal_trace::groups;
                 ++group)
                if (!waits(group) && (group < 4 || draw(40) == 0))
                    open.push_back(group);
            const auto which = draw(5);
            if (open.empty() || (which == 0 && open.size() < 2)) {
                step();
                continue;
            }
            const auto at = draw(open.size());
            const auto group = open[at];
            if (which == 0) {
                const auto other = open[(at + 1) % open.size()];
                append(
                  "pair",
                  {std::min(group, other), std::max(group, other)},
                  journal_lane::ordinary);
            } else {
                append(
                  which == 1 ? "freeing" : "single",
                  {group},
                  which == 1 ? journal_lane::freeing : journal_lane::ordinary);
            }
            // Each has its room before the next one is offered.
            while (!pending_.empty() && !pending_.back()->batch && step()) {
            }
        }
    }
    // Whether a batch of the group's is in no write yet.
    [[nodiscard]] bool waits(std::uint32_t group) const {
        return std::ranges::any_of(pending_, [&](const auto& of) {
            return std::ranges::contains(of->groups, group)
                   && (of->batch == 0 || trace_.waits(of->batch));
        });
    }
    // A group's first records are small, so they are a write of their own.
    void create(std::uint32_t group) {
        settle();
        const auto self = voter(static_cast<std::uint8_t>(7 + group));
        term_[group] = shard_->log->start_number();
        auto made = std::make_unique<call>();
        made->kind = "single";
        made->groups = {group};
        made->staged.batch.put_hard_state(
          handle(group),
          {log_term{term_[group]}, self, log_index{}, self.replica});
        made->entries.push_back(configured(term_[group], voters({7})));
        made->staged.append(handle(group), std::nullopt, made->entries);
        send(std::move(made), std::nullopt);
        settle();
    }
    // Another leader's entries, of a term above every one of ours. It replaces
    // none of its own, so it comes to a group once.
    void replace() {
        const auto group = static_cast<std::uint32_t>(
          draw(journal_trace::groups));
        const auto held = handle(group);
        if (!held->state() || opens_[group] || term_[group] > 100) return;
        settle();
        const auto& model = models_[group];
        const auto low = std::max(
          held->state()->commit.value() + 1, model.first());
        if (
          with_.drive.supply->down || !handle(group)->state() || opens_[group]
          || low > model.last())
            return;
        const auto index = low + draw(model.last() - low + 1);
        if (index == 1) return;
        term_[group] = shard_->log->start_number() + 100;
        const auto state = state_of(group);
        auto made = std::make_unique<call>();
        made->kind = "overwrite";
        made->groups = {group};
        made->index = index;
        made->staged.batch.put_hard_state(handle(group), state);
        made->entries.push_back(
          command(term_[group], ++seed_, filling(group, 1)));
        made->staged.append(handle(group), log_index{index}, made->entries);
        send(std::move(made), std::nullopt);
    }
    // Snapshots of both groups, each a write of its own.
    void mark() {
        for (std::uint32_t group = 0; group != journal_trace::groups; ++group) {
            settle_accepted();
            mark(group);
        }
        settle();
    }
    void mark(std::uint32_t group) {
        auto& model = models_[group];
        if (!handle(group)->state() || model.last() < model.first()) return;
        // The hard state that opens its log goes with it.
        opens_[group] = false;
        const auto marker = model.taken(model.last());
        auto made = std::make_unique<call>();
        made->staged.mark(handle(group), marker);
        made->staged.batch.compact(handle(group), marker.snapshot.last_index);
        made->batch = trace_.marked(group + 1, model.last());
        write(std::move(made));
        model.mark(marker);
        model.compact(model.last());
        follow();
    }
    // A group's own batch, accepted as it is called.
    void write(std::unique_ptr<call> made) {
        made->reported.emplace(made->staged.batch.reported());
        auto& of = *made;
        // Before the proposals that wait for the room it gives back.
        pending_.insert(
          std::ranges::find(
            pending_, 0U, [](const auto& one) { return one->batch; }),
          std::move(made));
        of.taken.emplace(shard_->log->write(of.staged.batch));
        journal_simulation::settle();
    }
    // The groups whose first entries lie in the oldest file give it up, those
    // with one entry carried and the others in a snapshot, as long as the
    // journal says that it needs that.
    void reclaim() {
        const auto lives = crashes_;
        for (std::uint32_t group = 0; group != journal_trace::groups; ++group) {
            settle_accepted();
            if (lives != crashes_) return;
            const auto& log = *shard_->log;
            if (!log.needs().oldest_file || !log.holds_oldest(*handle(group)))
                continue;
            // With the hard state that opens its log an entry of a block would
            // take two.
            if (
              models_[group].last() == models_[group].first() && !opens_[group])
                carry(group);
            else
                mark(group);
        }
        settle();
    }
    void carry(std::uint32_t group) {
        const auto held = handle(group);
        const auto& model = models_[group];
        trace_.reads(group + 1);
        auto made = std::make_unique<call>();
        made->kind = "carry";
        made->staged.carry(held, log_index{model.first()}, model.entries());
        // The group may go on before what was read is written.
        if (draw(3) == 0 && pending_.empty()) {
            const auto lives = crashes_;
            append("single", {group}, journal_lane::ordinary);
            follow();
            if (lives != crashes_) return;
            if (held->accepted_index().value() != model.first()) {
                const auto taken = shard_->log->write(made->staged.batch).get();
                BOOST_REQUIRE(
                  !taken && taken.error().code() == errc::invalid_argument);
                trace_.dropped(group + 1);
                return;
            }
        }
        made->batch = trace_.carried(
          {group + 1, model.last(), *model.term(model.last())});
        write(std::move(made));
        follow();
    }

    void crash(std::uint64_t within = 5) {
        if (crashes_ == most_crashes_) return;
        with_.drive.supply->cut = device_changes(with_.files) + draw(within);
    }
    void crashed() {
        ++crashes_;
        const bool dies = may_die_ && draw(2) == 0;
        if (dies)
            trace_.died([this] { return draw(4) != 0; });
        else
            trace_.lost_power();
        if (shard_->log) static_cast<void>(shard_->close());
        pending_.clear();
        accepted_.clear();
        power_back(with_, *shard_);
        if (dies) trace_.leave_readable();
        // At most one block between two starts that serve.
        if (!damaged_ && draw(3) == 0) {
            damaged_ = true;
            const auto held = trace_.held();
            const auto [file, block] = held[draw(held.size())];
            trace_.damage(file, block);
        }
        start();
    }

    const simulated& with_;
    std::unique_ptr<fake_shard> shard_;
    journal_trace trace_;
    numbers numbers_;
    std::uint64_t seed_{0};
    std::vector<log_model> models_;
    std::array<std::uint64_t, journal_trace::groups> term_{}, last_{};
    std::array<bool, journal_trace::groups> opens_{};
    std::deque<std::unique_ptr<call>> pending_;
    std::vector<call*> accepted_;
    // Whether a crash leaves nothing in flight, so that one may be the
    // process's alone.
    bool may_die_;
    unsigned most_crashes_, crashes_{0};
    std::uint64_t files_begun_{0};
    bool damaged_{false};
};

// One in twelve goes through every file more than once, with no crash to end
// it.
bool uses_files_again(std::uint64_t seed) { return seed % 12 == 4; }

std::string traced(std::uint64_t seed, unsigned rounds) {
    std::string module;
    fixture::environment_options options{.long_run = true};
    // What a power loss leaves of what was not durable: whole blocks, sectors,
    // sectors with garbage, parts of them, everything, nothing.
    using policy = simulation::fake_crash_policy;
    const std::array policies{
      policy{.data_percent = 50, .granule_bytes = unit},
      policy{.data_percent = 50},
      policy{.data_percent = 50, .corrupt_percent = 100},
      policy{.data_percent = 50, .granule_bytes = 64},
      policy{.data_percent = 100},
      policy{}};
    const auto which = seed % policies.size();
    options.crash = policies.at(which);
    simulate(
      [&](const simulated& with) {
          traced_run run{
            with,
            seed,
            which + 1 == policies.size(),
            uses_files_again(seed) ? 0U : 5U};
          module = run.run(rounds);
      },
      std::move(options))
      .get();
    return module;
}

// Kept where KWAQUE_TRACES says, for the model to be asked of them.
void keep(std::uint64_t seed, const std::string& module) {
    if (const auto* to = std::getenv("KWAQUE_TRACES"))
        std::ofstream{
          std::filesystem::path{to} / ("run-" + std::to_string(seed) + ".tla")}
          << module;
}
unsigned rounds_of(std::uint64_t seed) {
    if (uses_files_again(seed)) return 150;
    return 50 + 10 * static_cast<unsigned>(seed % 7);
}
} // namespace

// The checked-in runs are what the journal does. One that differs is written
// anew with KWAQUE_TRACES, and is then the model's to allow.
SEASTAR_THREAD_TEST_CASE(journal_traces_as_written) {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    BOOST_REQUIRE(directory && workspace);
    for (const std::uint64_t seed : {347U, 391U, 576U}) {
        const auto module = traced(seed, rounds_of(seed));
        keep(seed, module);
#if !defined(KWAQUE_SHUFFLED_TASKS)
        // The order of tasks is part of a run, and so are the requests that a
        // write goes to its device as.
        if (!bytes::native_charge_profile) continue;
        std::ifstream file{
          std::filesystem::path{directory} / workspace / "specs/journal/traces"
          / ("run-" + std::to_string(seed) + ".tla")};
        const std::string written{std::istreambuf_iterator<char>{file}, {}};
        BOOST_CHECK_MESSAGE(
          module == written, "the run of seed " << seed << " is another one");
#endif
    }
}

SEASTAR_THREAD_TEST_CASE(journal_traces_at_random) {
    const auto* from = std::getenv("KWAQUE_SWEEP_OFFSET");
    const auto first = 100 + 12 * (from ? std::strtoull(from, nullptr, 10) : 0);
    std::uint64_t left = 0, used_again = 0;
    for (auto seed = first; seed != first + 12; ++seed) {
        const auto module = traced(seed, rounds_of(seed));
        keep(seed, module);
        // The seal beside a file's first batches, which no start wrote.
        const std::string begun{"is |-> \"first\""};
        const std::string sealed{"is |-> \"ended\", w |-> \"seal\""};
        for (auto at = module.find(begun); at != std::string::npos;
             at = module.find(begun, at + 1)) {
            const auto down = module.find("is |-> \"power\"", at);
            left += module.find(sealed, at) < down ? 1 : 0;
            used_again += module.rfind("zeros\", w |-> \"front", at)
                              != std::string::npos
                            ? 1
                            : 0;
        }
    }
    // They say what they are for.
    BOOST_CHECK_GT(left, 0U);
    BOOST_CHECK_GT(used_again, 0U);
}
