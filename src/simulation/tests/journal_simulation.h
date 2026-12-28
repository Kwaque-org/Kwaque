#pragma once

#include "src/base/units.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/resource/resource_manager.h"
#include "src/runtime/deadline_wheel.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/fault.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/runtime/testing/reactor_tasks.h"
#include "src/runtime/time.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/storage/local_types.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/thread.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

// A shard's journal on a simulated device, whose power may go while any write
// or flush is in flight.
namespace kwaque::raft::testing::journal_simulation {
namespace fixture = kwaque::simulation::testing::local_store_fixture;
using simulation::fake_file_system;
using simulation::fake_file_test_access;
using simulation::fake_submission_kind;

// What has changed the device, or is on its way to.
inline std::uint64_t device_changes(const fake_file_system& files) {
    return fake_file_test_access::submitted(files, fake_submission_kind::write)
           + fake_file_test_access::submitted(
             files, fake_submission_kind::flush);
}
struct power final {
    fake_file_system* files;
    // The power goes once the device was asked for this many changes: what was
    // asked by then ends first, and what is asked on its end is in flight.
    std::optional<std::uint64_t> cut;
    // Or how many events of the device go by before it does, whatever they are:
    // an end of a write, a new name, a name gone.
    std::optional<std::uint64_t> events;
    bool down{false};
    // The crashes that found a write on its way.
    std::uint32_t torn{0};

    [[nodiscard]] bool due() const {
        return !down
               && ((cut && device_changes(*files) >= *cut) || events == 0U);
    }
};
// A fixed stream of numbers: what a case draws from is replayed by its seed.
class numbers final {
public:
    explicit numbers(std::uint64_t seed)
      : state_(seed) {}
    std::uint64_t operator()() {
        state_ += 0x9E3779B97F4A7C15;
        auto z = state_;
        z = (z ^ (z >> 30U)) * 0xBF58476D1CE4E5B9;
        z = (z ^ (z >> 27U)) * 0x94D049BB133111EB;
        return z ^ (z >> 31U);
    }
    std::uint64_t below(std::uint64_t most) { return (*this)() % most; }

private:
    std::uint64_t state_;
};
// Runs the device an event at a time, once nothing runs without it. When the
// power goes the operation waited for goes on, on a device that refuses
// everything.
struct power_driver final {
    fixture::ordered_driver drive;
    seastar::lw_shared_ptr<power> supply;

    [[nodiscard]] simulation::scheduler& events() const noexcept {
        return drive.events;
    }
    // One event of the device, or the power going. False when nothing is left
    // to run.
    seastar::future<bool> step() const {
        co_await runtime::testing::drain_reactor_tasks();
        if (supply->due()) {
            supply->down = true;
            if (supply->files->pending_writes() != 0) ++supply->torn;
            must(co_await drive.lifecycle(supply->files->crash()));
            co_return true;
        }
        if (events().pending_events() == 0) co_return false;
        simulation::testing::scheduler_driver_detail::run_next_batch(
          events(), 1);
        if (supply->events) --*supply->events;
        co_await runtime::testing::drain_reactor_tasks();
        co_return true;
    }
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> waiting) const {
        co_await runtime::testing::drain_reactor_tasks();
        while (!waiting.available())
            if (!co_await step() && !waiting.available())
                throw simulation::testing::scheduler_liveness_error{};
        if constexpr (std::is_void_v<T>)
            co_await std::move(waiting);
        else
            co_return co_await std::move(waiting);
    }
};
using fake_shard = shard_journal<fake_file_system, power_driver>;

// Everything that can run without the device, whose operations stay in flight.
inline void settle() { runtime::testing::drain_reactor_tasks().get(); }

// What one request to a device carries at most.
inline constexpr std::uint64_t request_bytes = bytes::native_charge_profile
                                                 ? 128_KiB
                                                 : 64_KiB;

// Files that a few writes fill, for few groups.
inline journal_config short_files(std::uint32_t files = 4) {
    auto config = small_journal();
    config.groups = 4;
    config.files = files;
    config.file_bytes = byte_count{1_MiB};
    config.cohort_bytes = byte_count{256_KiB};
    return config;
}

struct simulated final {
    fake_file_system& files;
    runtime::file_path root;
    storage::local_store_context owner;
    resource::resource_manager& manager;
    power_driver drive;
    runtime::deadlines_handle deadlines;

    [[nodiscard]] std::unique_ptr<fake_shard> journal(
      const journal_config& config = small_journal(),
      journal_options options = {}) const {
        return std::make_unique<fake_shard>(
          files, root, owner, manager, deadlines, drive, config, options);
    }
    // Another shard of the same store.
    [[nodiscard]] storage::local_store_context
    owner_of(std::uint32_t shard) const {
        return storage::local_store_context::make(
                 owner.cluster(), owner.broker(), owner.device(), shard)
          .value();
    }
    [[nodiscard]] std::uint64_t submitted(fake_submission_kind kind) const {
        return fake_file_test_access::submitted(files, kind);
    }
    // The operations at a point so far, on one file or on them all.
    [[nodiscard]] std::uint64_t
    occurrences(runtime::builtin_fault_point point) const {
        return fake_file_test_access::occurrences(files, point);
    }
    [[nodiscard]] std::uint64_t occurrences(
      runtime::builtin_fault_point point, const runtime::file_path& of) const {
        return fake_file_test_access::occurrences(files, point, object_of(of));
    }
    [[nodiscard]] simulation::fake_object_id
    object_of(const runtime::file_path& of) const {
        return must(
          fake_file_test_access::lookup(
            files, must(fake_file_test_access::resolve(files, of.value()))));
    }
    // What a file reads as, durable or not, asked of the device itself.
    [[nodiscard]] std::string visible(const runtime::file_path& of) const {
        const auto at = must(fake_file_test_access::resolve(files, of.value()));
        std::string text(
          must(fake_file_test_access::visible_size(files, at)), '\0');
        for (std::uint64_t from = 0; from != text.size(); from += 4096)
            static_cast<void>(must(
              fake_file_test_access::read(
                files,
                at,
                from,
                std::as_writable_bytes(std::span{text}.subspan(from, 4096)))));
        return text;
    }
    // Puts bytes in a file's cache, where they may be read and are not durable.
    void lay_readable(
      const runtime::file_path& of,
      std::uint64_t position,
      std::string_view data) const {
        const auto at = must(fake_file_test_access::resolve(files, of.value()));
        static_cast<void>(must(
          fake_file_test_access::write(
            files, at, position, std::as_bytes(std::span{data}))));
    }
    // Pages of the journal's file that a power loss would take.
    [[nodiscard]] std::size_t volatile_pages(const fake_shard& shard) const {
        return must(
          fake_file_test_access::volatile_page_count(
            files,
            must(fake_file_test_access::resolve(files, shard.path().value()))));
    }
};

template<typename Body>
seastar::future<>
simulate(Body body, fixture::environment_options options = {.long_run = true}) {
    return fixture::with_store_classes(
      [body = std::move(body)](
        auto& files,
        auto&,
        const auto& spec,
        resource::resource_manager& manager,
        auto drive,
        auto& timer) -> seastar::future<> {
          simulated with{
            files,
            spec.root,
            spec.shard_owner(0).value(),
            manager,
            {drive, seastar::make_lw_shared<power>(&files)},
            runtime::deadlines_handle{timer.deadlines()}};
          co_await seastar::async([&body, &with] { body(with); });
      },
      std::move(options));
}
// A proposal, from its offer to its report.
struct proposal final {
    explicit proposal(journal_durability durability = journal_durability::now)
      : batch(durability) {}
    staged_batch batch;
    std::optional<seastar::future<runtime::result<void>>> accepted, reported;

    void offer(
      fake_shard& shard,
      journal_lane lane = journal_lane::ordinary,
      seastar::abort_source* abort = nullptr,
      std::optional<runtime::monotonic_time> deadline = std::nullopt) {
        reported.emplace(batch.batch.reported());
        accepted.emplace(
          shard.log->propose(batch.batch, lane, abort, deadline));
    }
    void write(fake_shard& shard) {
        reported.emplace(batch.batch.reported());
        accepted.emplace(shard.log->write(batch.batch));
    }
    [[nodiscard]] bool is_accepted() { return answered() && *answer_; }
    [[nodiscard]] bool is_waiting() { return !answered(); }
    [[nodiscard]] std::optional<errc> refusal() {
        if (!answered() || *answer_) return std::nullopt;
        return answer_->error().code();
    }
    [[nodiscard]] bool is_reported() const { return reported->available(); }

private:
    bool answered() {
        if (!answer_ && accepted->available()) answer_ = accepted->get();
        return answer_.has_value();
    }
    std::optional<runtime::result<void>> answer_;
};
using proposals = std::vector<std::unique_ptr<proposal>>;

inline std::unique_ptr<proposal> offered(
  fake_shard& shard,
  const group_log_ptr& group,
  std::uint64_t seed,
  std::size_t size = 40,
  journal_lane lane = journal_lane::ordinary) {
    auto made = std::make_unique<proposal>();
    made->batch.append(group, std::nullopt, {command(1, seed, size)});
    made->offer(shard, lane);
    return made;
}
inline std::vector<group_log_ptr>
create(fake_shard& shard, std::uint32_t count) {
    std::vector<group_log_ptr> groups;
    for (std::uint32_t number = 0; number != count; ++number)
        groups.push_back(shard.create(number));
    return groups;
}
// Runs the device until the proposal is reported, and answers its report.
inline runtime::result<void> report(fake_shard& shard, proposal& of) {
    return shard.done(std::move(*of.reported));
}
// The entries records of one write.
inline std::vector<const journal_entries*> entry_records(const written& of) {
    std::vector<const journal_entries*> found;
    for (const auto& record : of)
        if (const auto* held = std::get_if<journal_entries>(&record.value))
            found.push_back(held);
    return found;
}

// One group of a journal and its model.
using twin = journal_contract::twin<fake_shard>;
// What a write begins at a multiple of.
inline constexpr std::uint64_t unit = 4096;

inline journal_options all_files(std::uint32_t free = 3) {
    return {.free_files = free};
}
inline std::unique_ptr<twin> made(fake_shard& shard, std::uint32_t number) {
    auto log = std::make_unique<twin>(shard, number);
    log->reading(false);
    log->create(1, {configured(1, voters({7}))});
    return log;
}
inline void fill(twin& log, std::size_t bytes = 60'000) {
    const auto at = log.model.last() + 1;
    log.append(at, {command(1, at, bytes)});
}
inline void fill_file(fake_shard& shard, twin& log) {
    const auto cuts = shard.log->statistics().cuts;
    while (shard.log->statistics().cuts == cuts)
        fill(log);
}
// Lets time go by, and what falls due in it happen.
inline void pass(const simulated& with, std::chrono::nanoseconds span) {
    struct alarm final : runtime::wheel_entry {
        alarm() noexcept
          : wheel_entry([](runtime::wheel_entry& entry) noexcept {
              static_cast<alarm&>(entry).rung = true;
          }) {}
        bool rung{false};
    } until;
    const auto at = *with.deadlines.now().checked_add(
      runtime::duration_of(span));
    BOOST_REQUIRE(
      with.deadlines.arm(until, at, runtime::deadline_wheel::precision::exact)
      == runtime::deadline_wheel::insertion::linked);
    while (!until.rung)
        with.drive.step().get();
}
// Lets what the journal does beside its writes end.
inline void idle(const simulated& with, fake_shard& shard, std::size_t free) {
    settle();
    while (shard.log->files_free() != free && with.drive.step().get()) {
    }
    BOOST_REQUIRE_EQUAL(shard.log->files_free(), free);
}
// Ends the journal and leaves what it wrote.
inline void end(fake_shard& shard) {
    must(shard.close());
    shard.log.reset();
}
// The same before anything certified its last write, as the death of its
// process leaves it.
inline void cut_off(fake_shard& shard) {
    const auto at = journal_records_end(
      shard.config.file_bytes, byte_count{unit});
    const auto bytes = journal_footers * unit;
    const auto files = 1 + shard.options.free_files;
    std::vector<std::string> footers;
    for (std::uint32_t file = 0; file != files; ++file)
        footers.push_back(shard.bytes(file, at, bytes));
    end(shard);
    for (std::uint32_t file = 0; file != files; ++file)
        shard.put(file, at, footers[file]);
}
inline void power_back(const simulated& with, fake_shard& shard) {
    shard.end();
    with.drive.supply->cut.reset();
    with.drive.supply->events.reset();
    with.drive.supply->down = false;
    with.files.power_on();
}
inline void lose_power(const simulated& with, fake_shard& shard) {
    with.drive.supply->down = true;
    must(with.drive.drive.lifecycle(with.files.crash()).get());
    power_back(with, shard);
}

// What a start would say, with nothing written by the read.
inline journal_report judged(
  const simulated& with, fake_shard& shard, journal_replay* replay = nullptr) {
    const auto before = device_changes(with.files);
    const auto found = must(shard.read(replay));
    auto report = found->report();
    shard.done(found->close());
    found->release();
    BOOST_CHECK_EQUAL(device_changes(with.files), before);
    return report;
}
inline const recovered_group* lost_group(const journal_report& of) {
    for (const auto& group : of.groups)
        if (group.lost) return &group;
    return nullptr;
}
// One thing of a random run that does not hold.
class broken final : public std::runtime_error {
public:
    broken(std::string word, const std::string& about)
      : std::runtime_error(about)
      , word_(std::move(word)) {}
    [[nodiscard]] const std::string& word() const noexcept { return word_; }

private:
    std::string word_;
};
// Changes a byte of a file for good, with no operation of the device's.
inline void
flip(const simulated& with, const runtime::file_path& of, std::uint64_t at) {
    const auto held = must(
      fake_file_test_access::resolve(with.files, of.value()));
    const std::array byte{
      std::byte{static_cast<unsigned char>(with.visible(of)[at] ^ 0x10)}};
    static_cast<void>(
      must(fake_file_test_access::write(with.files, held, at, byte)));
    must(fake_file_test_access::flush(with.files, held));
}
// A file beside the journal that takes the device's room but for `free` bytes,
// or less than a block more.
class ballast final {
public:
    ballast(const simulated& with, std::uint64_t free)
      : with_(with)
      , path_(runtime::file_path::make(with.root.value() + "/other").value()) {
        auto file = must(done(with_.files.open(
          path_,
          {.access = runtime::file_access::read_write,
           .create = true,
           .exclusive = true})));
        std::uint64_t at = 0;
        for (auto held = left(); held >= free + unit; held = left()) {
            const auto part = std::min(16 * unit, (held - free) / unit * unit);
            must(done(file.write(
              runtime::file_position{at}, bytes_of(std::string(part, 'x')))));
            at += part;
        }
        must(done(file.close()));
    }
    [[nodiscard]] std::uint64_t left() const {
        return must(done(with_.files.space(with_.root))).available().value();
    }
    void drop() { must(done(with_.files.remove_file(path_))); }

private:
    template<typename T>
    [[nodiscard]] T done(seastar::future<T> pending) const {
        return with_.drive.lifecycle(std::move(pending)).get();
    }
    const simulated& with_;
    runtime::file_path path_;
};
// Whether damage lies behind the content's end that a start found: only there
// does it take what was answered and nothing certified.
inline bool takes_the_end(
  const journal_report& told, std::uint32_t file, std::uint64_t at) {
    const auto& head = told.files.back();
    return file == head.number && at / unit >= head.content_end.value() / unit
           && at < told.tail_end.value();
}
// Where a record is: the n-th for which `is` holds, in a file.
template<typename Is>
const written_record&
find(const std::vector<written>& in, Is is, std::size_t nth = 0) {
    for (const auto& write : in)
        for (const auto& record : write)
            if (is(record) && nth-- == 0) return record;
    throw std::runtime_error("a case's file has no such record");
}
inline auto entries_of_group(std::uint32_t number) {
    return [number](const written_record& of) {
        const auto* held = std::get_if<journal_entries>(&of.value);
        return held && held->group() == vnode(number);
    };
}
template<typename T>
auto of_kind() {
    return [](const written_record& of) {
        return std::holds_alternative<T>(of.value);
    };
}

} // namespace kwaque::raft::testing::journal_simulation
