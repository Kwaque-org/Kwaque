#include "src/simulation/tests/journal_stage_run.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_files.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/journal_machine.h"
#include "src/runtime/file_position.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/journal_stage.h"
#include "src/simulation/tests/local_store_fixture.h"

#include <algorithm>
#include <array>
#include <deque>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace kwaque::simulation::testing {
namespace {
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;

// Commands often, and what is rare where it is.
enum class act : std::uint8_t {
    // `a` picks the group and `b` the key: of forty bytes, of a few blocks, or
    // of the most that there is.
    small,
    middle,
    large,
    // `a` % 8 + 1 large ones.
    burst,
    // One in this group and the next.
    pair,
    // Of the lane that frees space.
    freeing,
    // `a` % 16 + 1 events of the device.
    advance,
    // `a` % 4 + 1 seconds.
    pass,
    // Until every command is answered.
    settle,
    // Leaves `b` blocks free on the device, or what there was.
    fill,
    empty,
    // The newest snapshot of a group, or the oldest one that is held let go.
    hold,
    let_go,
    // With files of another size, if `a` is odd: those in use stay as they are.
    restart,
    // The power goes `a` + 256 * (`b` % 4) events from now.
    crash
};
constexpr std::array acts{act::small,   act::small, act::small,   act::middle,
                          act::middle,  act::large, act::large,   act::large,
                          act::burst,   act::burst, act::burst,   act::burst,
                          act::pair,    act::pair,  act::freeing, act::freeing,
                          act::advance, act::pass,  act::settle,  act::settle,
                          act::fill,    act::empty, act::hold,    act::let_go,
                          act::restart, act::crash, act::crash,   act::crash};

struct header final {
    std::uint32_t files, groups;
    std::size_t objects_a_page;
    std::uint8_t kept;
    // A bit is changed in a file of the journal's directory after a crash.
    bool damaged;
    // Writes take as long as they are drawn to.
    bool uneven;
    // What picks the damage, and what the device draws by.
    std::uint64_t places;
};

class stage_run final {
public:
    stage_run(
      const simulated& with,
      const header& how,
      std::span<const std::uint8_t> calls,
      journal_stage_report& report)
      : with_(with)
      , how_(how)
      , calls_(calls)
      , report_(report)
      , places_(how.places) {}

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
    using answer = seastar::future<journal_stage::driver::answer>;
    // A bit that was changed, in one of the journal's own files or beside them.
    struct flipped final {
        runtime::file_path path;
        std::optional<std::uint32_t> file;
        std::uint64_t at{0};
    };
    struct asked final {
        std::vector<std::uint32_t> groups;
        answer told;
    };

    // What cannot be closed is left behind: it would end the process, and with
    // it what went wrong before.
    void leave() noexcept {
        try {
            with_.drive.supply->cut.reset();
            with_.drive.supply->events.reset();
            held_.clear();
            if (on_ && on_->now) static_cast<void>(on_->close());
            asked_.clear();
            on_.reset();
        } catch (...) {
            static_cast<void>(on_.release());
        }
    }
    void go() {
        auto config = short_files(how_.files);
        config.groups = how_.groups;
        on_ = std::make_unique<journal_stage>(
          with_,
          config,
          journal_stage::options{
            .groups = how_.groups,
            .objects_a_page = how_.objects_a_page,
            .placed = &placed_,
            .served = [this](const journal_stage& on) { served(on); }});
        for (std::size_t i = 0; i + 3 <= calls_.size(); i += 3) {
            call(acts[calls_[i] % acts.size()], calls_[i + 1], calls_[i + 2]);
            go_on();
            look();
        }
        with_.drive.supply->events.reset();
        empty();
        held_.clear();
        settle();
        at_rest();
        restart();
        settle();
        count();
        if (const auto closed = on_->close(); !closed)
            throw broken{"failed", "a close: " + closed.error().render()};
        on_.reset();
        ++report_.lives;
    }

    [[nodiscard]] bool down() const { return with_.drive.supply->down; }
    void call(act what, std::uint8_t a, std::uint8_t b) {
        const auto group = a % how_.groups;
        switch (what) {
        case act::small:
            return ask({group}, b, 40);
        case act::middle:
            return ask({group}, b, 12'000);
        case act::large:
            return ask({group}, b, 60'000);
        case act::burst:
            for (unsigned i = 0; i != a % 8U + 1; ++i)
                ask({b % how_.groups}, a + i, 60'000);
            return;
        case act::pair:
            if (how_.groups != 1)
                ask({group, (group + 1) % how_.groups}, b, 2'000);
            return;
        case act::freeing:
            return ask({group}, b, 4'000, journal_lane::freeing);
        case act::advance:
            for (unsigned i = 0; i != a % 16U + 1 && step(); ++i) {
            }
            return;
        case act::pass:
            return pass(a % 4U + 1);
        case act::settle:
            // Commands wait as long as the device is full.
            return ballast_ != 0 ? pass(2) : settle();
        case act::fill:
            return fill(b);
        case act::empty:
            return empty();
        case act::hold:
            if (held_.size() == 4) return;
            if (auto newest = on_->snapshots->newest(*on_->group(group)))
                held_.push_back(std::move(*newest));
            return;
        case act::let_go:
            if (!held_.empty()) held_.pop_front();
            return;
        case act::restart:
            empty();
            held_.clear();
            settle();
            if (!down())
                restart(byte_count{1_MiB + (a % 2 == 0 ? 0_KiB : 256_KiB)});
            return;
        case act::crash:
            if (!with_.drive.supply->events)
                with_.drive.supply->events = a + 256U * (b % 4U);
            return;
        }
    }

    // One event of the device. False once the power is gone or nothing is left.
    bool step() {
        if (down() || !with_.drive.step().get()) return false;
        look();
        return !down();
    }
    // Takes the answers that came.
    void look(bool crashed = false) {
        std::erase_if(asked_, [this, crashed](asked& one) {
            if (!one.told.available()) return false;
            const auto told = one.told.get();
            if (!told) {
                if (!crashed && !down() && !ended())
                    throw broken{
                      "refused", "a command: " + told.error().cause.render()};
                return true;
            }
            ++report_.answered;
            answered(one.groups[0], told->first);
            if (told->second) answered(one.groups[1], *told->second);
            return true;
        });
    }
    // The group's log begins with its configuration.
    void answered(std::uint32_t group, std::uint64_t commands) {
        auto& last = answered_[vnode(group)];
        last = std::max(last, commands + 1);
    }
    [[nodiscard]] bool ended() const {
        return on_->shard->log && on_->shard->log->failure().failed();
    }

    void ask(
      std::vector<std::uint32_t> groups,
      std::uint64_t key,
      std::size_t bytes,
      journal_lane lane = journal_lane::ordinary) {
        if (asked_.size() == 64) return;
        std::vector<journal_stage::driver::command> commands;
        for (const auto group : groups)
            commands.push_back(
              {on_->group(group),
               bytes_of(table_machine::setting(key, ++value_, bytes))});
        auto told = commands.size() == 1
                      ? on_->now->propose(std::move(commands[0]), lane)
                      : on_->now->propose(
                          std::move(commands[0]), std::move(commands[1]), lane);
        asked_.push_back({std::move(groups), std::move(told)});
        journal_simulation::settle();
    }

    void pass(std::uint64_t seconds) {
        const auto from = with_.deadlines.now();
        const auto span = seconds * 1'000'000'000;
        while (with_.deadlines.now().checked_elapsed_since(from)->nanoseconds()
                 < span
               && step()) {
        }
    }
    // What nothing holds back is answered within seconds.
    void settle() {
        const auto from = with_.deadlines.now();
        while (!asked_.empty() && !down()) {
            if (!step() && !down() && !asked_.empty())
                throw broken{"hang", state("a command is never answered")};
            if (
              with_.deadlines.now().checked_elapsed_since(from)->nanoseconds()
              > 60'000'000'000)
                throw broken{"hang", state("a command waits for a minute")};
        }
    }
    [[nodiscard]] std::string state(const std::string& about) const {
        const auto& log = *on_->shard->log;
        const auto& done = on_->snapshots->statistics();
        std::string groups;
        for (std::uint32_t number = 0; number != how_.groups; ++number) {
            const auto of = on_->group(number);
            groups += "; group " + std::to_string(number) + " "
                      + std::to_string(of->first_index().value()) + " to "
                      + std::to_string(of->last_index().value()) + " applied "
                      + std::to_string(of->applied().value()) + " accepted "
                      + std::to_string(of->accepted_index().value())
                      + (log.holds_oldest(*of) ? " holds the oldest" : "");
        }
        return about + groups + ": " + std::to_string(asked_.size())
               + " asked, " + std::to_string(log.files_in_use())
               + " files in use, " + std::to_string(log.files_free())
               + " free, needs " + (log.needs().oldest_file ? "a file " : "")
               + (log.needs().histories ? "memory" : "") + ", "
               + std::to_string(done.marked) + " snapshots, "
               + std::to_string(done.refused) + " refused, "
               + std::to_string(left_) + " bytes left, "
               + std::to_string(held_.size()) + " held";
    }
    // With nothing asked and room on the device, the journal comes to need
    // nothing, and every file beside it has a name for a reason.
    void at_rest() {
        if (down()) return;
        pass(3);
        if (down()) return;
        if (const auto space = done(with_.files.space(with_.root)))
            left_ = space->available().value();
        if (on_->shard->log->needs().any())
            throw broken{"room", state("a journal at rest")};
        if (on_->shard->told_waiting)
            throw broken{"room", state("nobody waits, and it is not told")};
        names(*on_, "a journal at rest");
        if (
          ended() || on_->snapshot_failures != 0
          || on_->reclaimer_failures != 0)
            throw broken{
              "failed",
              state(
                "a journal on a sound device, " + on_->snapshot_failure
                + (ended() && on_->shard->log->failure().error()
                     ? on_->shard->log->failure().error()->render()
                     : std::string{}))};
    }
    static void names(const journal_stage& on, const std::string& where) {
        const auto there = on.others(), named = on.named();
        if (there == named) return;
        std::string about = where + " has";
        for (const auto& one : there)
            about += (named.contains(one) ? " " : " unnamed ") + one;
        for (const auto& one : named)
            if (!there.contains(one)) about += ", not " + one;
        throw broken{"names", about};
    }

    // The device: a file of nobody's takes what is to be missing.
    [[nodiscard]] runtime::file_path other() const {
        return runtime::file_path::make(with_.root.value() + "/other").value();
    }
    template<typename T>
    T done(seastar::future<T> pending) {
        return on_->shard->done(std::move(pending));
    }
    void fill(std::uint64_t blocks) {
        if (ballast_ != 0 || down()) return;
        const auto space = done(with_.files.space(with_.root));
        if (!space) return;
        const auto left = space->available().value();
        if (left <= blocks * unit) return;
        auto file = done(with_.files.open(
          other(),
          {.access = runtime::file_access::read_write,
           .create = true,
           .exclusive = true}));
        if (!file) return;
        ballast_ = 1;
        // Written in large pieces, whatever the device still takes.
        const auto size = left - blocks * unit;
        for (std::uint64_t at = 0; at < size && !down();) {
            const auto part = std::min<std::uint64_t>(size - at, 1_MiB);
            if (!done(file->write(
                  runtime::file_position{at},
                  bytes_of(std::string(part, 'x')))))
                break;
            at += part;
        }
        static_cast<void>(done(file->close()));
    }
    void empty() {
        if (ballast_ != 0 && !down()) remove_ballast();
    }
    // For good: the device has its room back once no crash brings it back.
    void remove_ballast() {
        static_cast<void>(done(with_.files.remove_file(other())));
        if (done(with_.files.sync_directory(with_.root))) ballast_ = 0;
    }

    // Lives -----------------------------------------------------------------
    void count() {
        const auto& given = on_->snapshots->statistics();
        report_.carried += on_->reclaimer->statistics().carried;
        report_.snapshots += given.marked;
        report_.refused += given.refused;
        report_.files_begun += on_->shard->log->statistics().cuts;
    }
    void restart(std::optional<byte_count> file_bytes = std::nullopt) {
        count();
        if (const auto closed = on_->close(); !closed && !down())
            throw broken{"failed", "a close: " + closed.error().render()};
        if (!down()) {
            on_->shard->log.reset();
            if (file_bytes) on_->shard->configure(how_.files, *file_bytes);
            starts();
        }
        go_on();
    }
    // Starts again once the power went.
    void go_on() {
        while (down()) {
            held_.clear();
            if (on_->now) count();
            on_->crashed();
            look(true);
            asked_.clear();
            // What takes the device's room goes first: a crash may have brought
            // it back.
            remove_ballast();
            flipped_ = how_.damaged ? damage() : std::nullopt;
            if (flipped_ && !sound()) {
                // It is undone, and the start then has everything.
                ++report_.damage_refused;
                flip(with_, flipped_->path, flipped_->at);
                flipped_.reset();
            }
            starts();
            flipped_.reset();
        }
    }
    // Whether a start would serve, snapshots and all.
    [[nodiscard]] bool sound() {
        auto replay = on_->shard->replaying(
          [](const group_log&, log_index, journal_entries&) {
              return seastar::make_ready_future<runtime::result<void>>(
                runtime::result<void>{});
          });
        return judged(with_, *on_->shard, &replay).verdict
               == journal_verdict::sound;
    }
    // One that the power goes in is begun again by go_on().
    void starts() {
        ++report_.lives;
        try {
            const auto started = on_->start();
            if (!started && !down())
                throw broken{"refused", "a start: " + started.error().render()};
        } catch (const std::exception&) {
            if (!down()) throw;
        }
    }
    // What a start serves: each group as its commands up to its last entry left
    // it, and none that was answered is missing, but where the damage took a
    // write that nothing certified.
    void served(const journal_stage& on) {
        for (std::uint32_t number = 0; number != how_.groups; ++number) {
            const auto id = vnode(number);
            const auto last = on.group(number)->last_index().value();
            auto& placed = placed_[id];
            placed.erase(placed.upper_bound(last), placed.end());
            table expected;
            for (const auto& [index, set] : placed)
                expected.set(set.first, set.second, log_index{index});
            const auto found = on.state.tables.find(id);
            const auto& is = found == on.state.tables.end() ? table{}
                                                            : found->second;
            if (is != expected)
                throw broken{
                  "lost",
                  "group " + std::to_string(number) + " to entry "
                    + std::to_string(last) + " has "
                    + std::to_string(is.commands) + " commands, not "
                    + std::to_string(expected.commands)};
            if (last < answered_[id] && !in_the_way())
                throw broken{
                  "lost",
                  "group " + std::to_string(number) + " ends at "
                    + std::to_string(last) + ", and "
                    + std::to_string(answered_[id]) + " was answered"};
            answered_[id] = std::min(answered_[id], last);
        }
        names(on, "a start");
    }

    // A snapshot takes nothing with it that was answered.
    [[nodiscard]] bool in_the_way() const {
        return flipped_ && flipped_->file
               && takes_the_end(
                 on_->shard->report, *flipped_->file, flipped_->at);
    }

    std::uint64_t place() {
        places_ = places_ * 6364136223846793005ULL + 1442695040888963407ULL;
        return places_ >> 33U;
    }
    // A bit of a block that holds something, in a snapshot as often as in the
    // journal's own files.
    std::optional<flipped> damage() {
        std::vector<flipped> files;
        const auto names = on_->others();
        if (!names.empty() && place() % 2 == 0)
            for (const auto& name : names)
                files.push_back(
                  {runtime::file_path::make(
                     on_->shard->directory_path().value() + "/" + name)
                     .value(),
                   std::nullopt});
        else
            for (std::uint32_t file = 0; file != how_.files; ++file)
                files.push_back({on_->shard->path(file), file});
        auto one = files[place() % files.size()];
        const auto text = with_.visible(one.path);
        std::vector<std::uint64_t> held;
        for (std::uint64_t at = 0; at < text.size(); at += unit)
            if (
              const auto first = text.find_first_not_of('\0', at);
              first < at + unit)
                held.push_back(first);
        if (held.empty()) return std::nullopt;
        one.at = held[place() % held.size()];
        // Not only what a block begins with.
        if (place() % 2 == 0) one.at += place() % (unit - one.at % unit);
        one.at = std::min<std::uint64_t>(one.at, text.size() - 1);
        flip(with_, one.path, one.at);
        return one;
    }

    const simulated& with_;
    const header& how_;
    std::span<const std::uint8_t> calls_;
    journal_stage_report& report_;
    std::uint64_t places_;
    table_machine::places placed_;
    // The last entry of each group's that was answered.
    std::map<group_id, std::uint64_t> answered_;
    std::unique_ptr<journal_stage> on_;
    std::vector<asked> asked_;
    std::deque<journal_stage::snapshots_of::held_snapshot> held_;
    std::uint64_t value_{0}, ballast_{0};
    // On the device, when it was last asked.
    std::uint64_t left_{0};
    std::optional<flipped> flipped_;
};
} // namespace

journal_stage_report run_journal_stage(std::span<const std::uint8_t> bytes) {
    const auto at = [&bytes](std::size_t index) -> std::uint32_t {
        return index < bytes.size() ? bytes[index] : 0U;
    };
    constexpr std::array<std::size_t, 4> pages{4088, 200, 8, 1};
    const header how{
      .files = 4 + at(0) % 3,
      .groups = 1 + at(1) % 6,
      .objects_a_page = pages[at(2) % pages.size()],
      .kept = static_cast<std::uint8_t>(at(3) % 5 * 25),
      .damaged = at(4) % 4 == 3,
      .uneven = at(4) % 8 > 3,
      .places = 1 + at(5) + 256 * at(6) + 65'536 * at(7)};
    journal_stage_report report;
    fixture::environment_options options{.long_run = true, .seed = how.places};
    if (how.uneven)
        options.write_latency = {{}, runtime::monotonic_duration{1000}};
    options.crash = fake_crash_policy{.data_percent = how.kept};
    options.capacity = byte_count{(how.files + 4) * 1_MiB};
    const auto calls = bytes.size() <= 8 ? std::span<const std::uint8_t>{}
                                         : bytes.subspan(8);
    try {
        simulate(
          [&](const simulated& with) {
              stage_run run{with, how, calls, report};
              run.run();
          },
          std::move(options))
          .get();
    } catch (const broken& what) {
        report.word = what.word();
        report.about = what.what();
    } catch (const scheduler_liveness_error& hung) {
        report.word = "hang";
        report.about = hung.what();
    } catch (const std::exception& failure) {
        report.word = "threw";
        report.about = failure.what();
    }
    return report;
}

} // namespace kwaque::simulation::testing
