#include "src/base/units.h"
#include "src/broker/native_store_test_support.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/tests/journal_harness.h"
#include "src/runtime/production/file.h"
#include "src/runtime/testing/test_directory.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/when_all.hh>
#include <seastar/testing/perf_tests.hh>
#include <seastar/util/tmp_file.hh>

#include <algorithm>
#include <array>
#include <chrono>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

// A shard's metadata journal on native files: from a proposal's offer to its
// report, with every write synchronized. One line a case:
//
//   journal_cost case=idle commits=... p50_us=... p99_us=... p999_us=...
//
// The fixed-rate case runs beside whatever else uses the device: with the
// engine's fixed-rate append benchmark started on the same file system it says
// what each log costs the other.
//
// KWAQUE_JOURNAL_COMMITS: a case's commits. KWAQUE_JOURNAL_RATE: commits a
// second at the fixed rate. KWAQUE_JOURNAL_GROUPS: the groups that commit.
namespace kwaque::broker {
namespace {
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using clock = std::chrono::steady_clock;
using native_shard = shard_journal<
  runtime::production::file_system,
  broker::testing::waiting_driver>;

std::uint64_t setting(const char* name, std::uint64_t fallback) {
    const auto* given = std::getenv(name);
    if (given == nullptr) return fallback;
    char* end = nullptr;
    const auto value = std::strtoull(given, &end, 10);
    if (end == given || *end != '\0' || value == 0)
        throw std::invalid_argument(std::string{name} + " is no count");
    return value;
}
// A second or two on a device that takes a synchronized write in a fraction of
// a millisecond. Once is enough where only the case itself is tested.
std::uint64_t commits(std::uint64_t fallback) {
    return setting("KWAQUE_JOURNAL_COMMITS", fallback);
}
constexpr std::size_t command_bytes = 512;

class latencies final {
public:
    void add(clock::duration took) {
        nanoseconds_.push_back(
          std::chrono::duration_cast<std::chrono::nanoseconds>(took).count());
    }
    [[nodiscard]] std::size_t count() const { return nanoseconds_.size(); }
    // In microseconds.
    [[nodiscard]] double at(double quantile) {
        if (nanoseconds_.empty()) return 0;
        const auto nth = std::min(
          nanoseconds_.size() - 1,
          static_cast<std::size_t>(
            quantile * static_cast<double>(nanoseconds_.size())));
        const auto place = nanoseconds_.begin()
                           + static_cast<std::ptrdiff_t>(nth);
        std::nth_element(nanoseconds_.begin(), place, nanoseconds_.end());
        return static_cast<double>(*place) / 1000;
    }
    void print() {
        std::printf(
          " commits=%zu p50_us=%.1f p99_us=%.1f p999_us=%.1f max_us=%.1f",
          count(),
          at(0.5),
          at(0.99),
          at(0.999),
          at(1));
    }

private:
    std::deque<std::int64_t> nanoseconds_;
};

struct device_use final {
    std::uint64_t writes, bytes, flushes;
    static device_use now() {
        const auto& io = seastar::engine().get_io_stats();
        return {io.aio_writes, io.aio_write_bytes, io.fsyncs};
    }
    void print(clock::duration took) const {
        const auto seconds = std::chrono::duration<double>(took).count();
        const auto end = now();
        std::printf(
          " writes_s=%.0f write_mb_s=%.2f flushes=%" PRIu64,
          static_cast<double>(end.writes - writes) / seconds,
          static_cast<double>(end.bytes - bytes) / seconds / 1e6,
          end.flushes - flushes);
    }
};

struct commit final {
    staged_batch batch;
    clock::time_point from;
};

class bench final {
public:
    explicit bench(native_shard& shard, std::uint32_t groups)
      : shard_(shard) {
        for (std::uint32_t number = 0; number != groups; ++number)
            groups_.push_back(shard.create(number));
    }

    // One at a time, each on a journal with nothing to do.
    void idle(std::uint64_t count) {
        latencies ordinary, crossing;
        const auto began = clock::now();
        const auto before = device_use::now();
        for (std::uint64_t i = 0; i != count; ++i) {
            make_room();
            const auto cuts = shard_.log->statistics().cuts;
            const auto from = clock::now();
            one(i, from).get();
            const auto took = clock::now() - from;
            (shard_.log->statistics().cuts == cuts ? ordinary : crossing)
              .add(took);
        }
        const auto took = clock::now() - began;
        std::printf("journal_cost case=idle groups=%zu", groups_.size());
        ordinary.print();
        // The commits that began a file waited for its first write as well.
        std::printf(
          " file_begun=%zu file_begun_p50_us=%.1f file_begun_max_us=%.1f",
          crossing.count(),
          crossing.at(0.5),
          crossing.at(1));
        before.print(took);
        std::printf("\n");
    }
    // All at once, as when every range of a shard rolls: until the last answer.
    void together(std::uint64_t count) {
        make_room();
        const auto writes = shard_.log->statistics().writes;
        latencies each;
        std::vector<seastar::future<>> asked;
        asked.reserve(count);
        const auto from = clock::now();
        for (std::uint64_t i = 0; i != count; ++i)
            asked.push_back(one(i, from, &each));
        seastar::when_all_succeed(asked.begin(), asked.end()).get();
        std::printf("journal_cost case=together groups=%zu", groups_.size());
        each.print();
        std::printf(
          " journal_writes=%" PRIu64 "\n",
          shard_.log->statistics().writes - writes);
    }
    // Planned at random moments, so many a second, whatever the ones before
    // take: evenly spaced ones would never meet a write that is shorter than
    // the space between them.
    void fixed_rate(std::uint64_t count, std::uint64_t rate) {
        latencies each;
        std::deque<seastar::future<>> asked;
        std::uint64_t behind = 0;
        std::mt19937_64 draws{1};
        std::exponential_distribution<double> gap{static_cast<double>(rate)};
        const auto began = clock::now() + std::chrono::milliseconds{1};
        const auto before = device_use::now();
        auto planned = began;
        for (std::uint64_t i = 0; i != count; ++i) {
            planned += std::chrono::duration_cast<clock::duration>(
              std::chrono::duration<double>{gap(draws)});
            if (const auto left = planned - clock::now(); left.count() > 0)
                seastar::sleep(left).get();
            make_room();
            while (!asked.empty() && asked.front().available()) {
                asked.front().get();
                asked.pop_front();
            }
            behind += asked.empty() ? 0 : 1;
            asked.push_back(one(i, planned, &each));
        }
        for (auto& last : asked)
            last.get();
        const auto took = clock::now() - began;
        std::printf(
          "journal_cost case=fixed_rate groups=%zu rate=%" PRIu64,
          groups_.size(),
          rate);
        each.print();
        std::printf(
          " during_a_write=%.3f",
          static_cast<double>(behind) / static_cast<double>(count));
        before.print(took);
        std::printf("\n");
    }

    void finish() {
        std::exchange(room_, seastar::make_ready_future<>()).get();
    }

private:
    seastar::future<>
    one(std::uint64_t seed, clock::time_point from, latencies* into = nullptr) {
        const auto& group = groups_[seed % groups_.size()];
        auto made = std::make_unique<staged_batch>();
        made->append(
          group, std::nullopt, {command(term(group), seed, command_bytes)});
        must(co_await shard_.log->propose(made->batch, journal_lane::ordinary));
        must(co_await made->batch.reported());
        if (into) into->add(clock::now() - from);
    }
    static std::uint64_t term(const group_log_ptr& group) {
        return group->state()->term.value();
    }
    // As snapshots do it: once a file is left, every group forgets its entries.
    // A commit does not wait for it.
    void make_room() {
        if (!room_.available() || shard_.log->files_in_use() < 2) return;
        room_ = release_files();
    }
    seastar::future<> release_files() {
        for (const auto& group : groups_) {
            const auto last = group->last_index();
            if (last < group->first_index() || last != group->accepted_index())
                continue;
            staged_batch done;
            done.mark(
              group,
              {group->id(),
               snapshot_marker_kind::taken,
               reference(last.value(), term(group)),
               group->encoded_chain(),
               voters({7})});
            done.batch.compact(group, last);
            must(co_await shard_.log->write(done.batch));
            must(co_await done.batch.reported());
        }
    }

    native_shard& shard_;
    std::vector<group_log_ptr> groups_;
    seastar::future<> room_{seastar::make_ready_future<>()};
};

struct journal_cost {
    template<typename Case>
    seastar::future<std::size_t> on_journal(Case of) {
        co_await seastar::tmp_dir::do_with(
          runtime::testing::test_directory_template(),
          seastar::coroutine::lambda(
            [&of](seastar::tmp_dir& directory) -> seastar::future<> {
                co_await broker::testing::with_native_classes(
                  std::array{directory.get_path() / "store"},
                  broker::testing::one_device,
                  [&of](
                    auto& files,
                    auto&,
                    const auto& devices,
                    resource::resource_manager& manager,
                    auto,
                    auto& timer) -> seastar::future<> {
                      co_await seastar::async([&] {
                          auto config = small_journal();
                          config.files = 8;
                          config.file_bytes = byte_count{16_MiB};
                          config.history_bytes = byte_count{16_MiB};
                          native_shard shard{
                            files,
                            devices[0].root,
                            devices[0].shard_owner(0).value(),
                            manager,
                            runtime::deadlines_handle{timer.deadlines()},
                            {},
                            config,
                            {.free_files = 7}};
                          bench measured{
                            shard,
                            static_cast<std::uint32_t>(
                              setting("KWAQUE_JOURNAL_GROUPS", 64))};
                          of(measured);
                          measured.finish();
                          must(shard.close());
                      });
                  });
            }));
        co_return 1;
    }
};
} // namespace

PERF_TEST_F(journal_cost, idle) {
    return on_journal([](bench& of) { of.idle(commits(5000)); });
}
PERF_TEST_F(journal_cost, together) {
    return on_journal([](bench& of) { of.together(1024); });
}
PERF_TEST_F(journal_cost, fixed_rate) {
    return on_journal([](bench& of) {
        const auto rate = setting("KWAQUE_JOURNAL_RATE", 1000);
        of.fixed_rate(commits(2 * rate), rate);
    });
}
} // namespace kwaque::broker
