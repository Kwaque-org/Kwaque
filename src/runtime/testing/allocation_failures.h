#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/later.hh>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <ranges>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <vector>

// Fails the allocations of one window of a test a point at a time. A
// coroutine's frame, a continuation, a shared future's waiter and an item sent
// to another shard are allocated where a failure ends the process: they are
// neither failed nor counted here. Nor is there one for a task's queue place
// once grow_task_queue() made room.
namespace kwaque::runtime::testing {

inline constexpr bool allocation_failures_available =
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
  true;
#else
  false;
#endif
inline constexpr bool live_objects_counted =
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
  false;
#else
  true;
#endif

// What this shard's allocator holds live. Zero where it does not count.
[[nodiscard]] inline std::uint64_t live_objects() noexcept {
    return seastar::memory::stats().live_objects();
}

// One round's window: its chosen allocation fails and nothing else, as the
// injector fails one and disarms. Nothing fails before open() or after close().
class allocation_window final {
public:
    // A window that fails nothing counts its allocation points.
    static constexpr std::uint64_t never = UINT64_MAX;

    explicit allocation_window(std::uint64_t at) noexcept
      : at_(at) {}
    allocation_window(const allocation_window&) = delete;
    allocation_window& operator=(const allocation_window&) = delete;
    ~allocation_window() { close(); }

    void open() noexcept {
        auto& injector = seastar::memory::local_failure_injector();
        begin_ = injector.alloc_count();
        open_ = true;
        if (at_ != never) injector.fail_after(at_);
    }
    void close() noexcept {
        if (!open_) return;
        auto& injector = seastar::memory::local_failure_injector();
        injector.cancel();
        open_ = false;
        points_ += injector.alloc_count() - begin_;
    }
    // Where the open window's second phase begins: a sampled sweep fails as
    // many points of each, however few of the window's points one has.
    void divide() noexcept {
        if (open_ && divided_ == 0)
            divided_ = seastar::memory::local_failure_injector().alloc_count()
                       - begin_;
    }
    [[nodiscard]] std::uint64_t at() const noexcept { return at_; }
    [[nodiscard]] std::uint64_t failures() const noexcept { return failures_; }
    [[nodiscard]] std::uint64_t points() const noexcept { return points_; }
    // The points before its second phase; none when it was not divided.
    [[nodiscard]] std::uint64_t divided() const noexcept { return divided_; }

    // The injector's action while a round runs.
    void fail() {
        ++failures_;
        throw std::bad_alloc();
    }

private:
    std::uint64_t at_;
    std::uint64_t begin_{0}, points_{0}, divided_{0}, failures_{0};
    bool open_{false};
};

struct allocation_sweep final {
    // Allocation points of the window in the round that failed none, and those
    // before its second phase.
    std::uint64_t points{0}, divided{0};
    std::uint64_t rounds{0};
    std::uint64_t failed{0};
    // Rounds that left more objects live than they found, twice running.
    std::uint64_t leaks{0};
    // The offset the sample was taken at, and the points it failed.
    std::uint64_t offset{0};
    std::vector<std::uint64_t> chosen;
};

// A sweep offset written as `set`: 0 when there is none; a count otherwise,
// and anything else is refused.
[[nodiscard]] inline std::uint64_t parse_sweep_offset(const char* set) {
    if (set == nullptr) return 0;
    std::uint64_t offset = 0;
    const auto end = set + std::strlen(set);
    const auto [last, parsed] = std::from_chars(set, end, offset);
    if (parsed != std::errc{} || last != end || last == set)
        throw std::invalid_argument("KWAQUE_SWEEP_OFFSET is not a count");
    return offset;
}

// The offset that places a sampled sweep's point within each stride: the
// KWAQUE_SWEEP_OFFSET environment variable, so a run whose sample moved is
// replayed by setting it; 0 when it is not set. Tests read the variable and
// never write it: every case of a binary shares the process's environment.
[[nodiscard]] inline std::uint64_t sweep_offset() {
    return parse_sweep_offset(std::getenv("KWAQUE_SWEEP_OFFSET"));
}

// The position within a stride of `stride` points that `offset` places a
// sampled sweep's point at: the fraction offset × 2⁶⁴/φ modulo 2⁶⁴ of the
// stride, a Weyl sequence of the golden ratio (multiplicative hashing).
// Successive offsets spread across the stride instead of stepping through it
// a point at a time: the first n split it into gaps of at most three lengths
// (the three-distance theorem), each about stride ÷ n. Offset 0 is position 0.
[[nodiscard]] constexpr std::uint64_t
stride_position(std::uint64_t offset, std::uint64_t stride) noexcept {
    // ⌊2⁶⁴/φ⌋.
    constexpr std::uint64_t golden = 0x9E3779B97F4A7C15;
    const std::uint64_t fraction = offset * golden;
    return static_cast<std::uint64_t>(
      (static_cast<unsigned __int128>(fraction) * stride) >> 64U);
}

// The points a sweep of `sample` fails of a window of `points`: every one
// when `sample` is zero; otherwise one in each of `sample` strides of
// ⌊points / sample⌋, at the position `offset` gives within the stride
// (stride_position()), so sweeps at different offsets fail different points
// of one window and, over runs, points spread across each stride.
[[nodiscard]] inline std::vector<std::uint64_t> sampled_allocation_points(
  std::uint64_t points, std::uint64_t sample, std::uint64_t offset) {
    const auto count = sample == 0 ? points : std::min(sample, points);
    std::vector<std::uint64_t> chosen;
    if (count == 0) return chosen;
    chosen.reserve(count);
    const auto within = stride_position(offset, points / count);
    for (std::uint64_t i = 0; i != count; ++i)
        chosen.push_back(i * points / count + within);
    return chosen;
}

// Makes room for many ready tasks of a group before a window opens. Seastar
// grows that queue where nothing may throw: refused there, an allocation ends
// the process, and says nothing of what is swept.
inline seastar::future<> grow_task_queue(seastar::scheduling_group group) {
    static constexpr int tasks = 1024;
    return seastar::with_scheduling_group(group, [] {
        return seastar::parallel_for_each(
          std::views::iota(0, tasks), [](int) { return seastar::yield(); });
    });
}

// Runs round(window) once with nothing failing, counting the window's
// allocation points, then once for each point with that point failing (about
// `sample` of each phase's when not zero, placed in their strides by `offset`).
// A round
// that leaves more objects live than it found is run again: a leak grows
// again. Called on a Seastar thread.
template<typename Round>
allocation_sweep sweep_allocation_failures(
  std::uint64_t sample, Round round, std::uint64_t offset = sweep_offset()) {
    auto& injector = seastar::memory::local_failure_injector();
    allocation_sweep swept;
    // What a round left live beyond what it found.
    const auto run = [&](std::uint64_t at) {
        const auto before = live_objects();
        allocation_window window{at};
        injector.run_with_callback(
          [&window] { window.fail(); }, [&] { round(window); });
        window.close();
        ++swept.rounds;
        swept.failed += window.failures() != 0 ? 1 : 0;
        if (at == allocation_window::never) {
            swept.points = window.points();
            swept.divided = window.divided();
        }
        const auto after = live_objects();
        return after > before ? after - before : 0;
    };
    // The first round also makes what the process makes once.
    static_cast<void>(run(allocation_window::never));
    static_cast<void>(run(allocation_window::never));
    swept.offset = offset;
    swept.chosen = sampled_allocation_points(
      swept.divided != 0 ? swept.divided : swept.points, sample, offset);
    if (swept.divided != 0)
        for (const auto at : sampled_allocation_points(
               swept.points - swept.divided, sample, offset))
            swept.chosen.push_back(swept.divided + at);
    for (const auto at : swept.chosen)
        if (run(at) != 0 && run(at) != 0) ++swept.leaks;
    return swept;
}

// Prints what a sweep named `name` failed, and for a sampled one the offset it
// took and its points, which a failure replays by setting KWAQUE_SWEEP_OFFSET
// to the offset.
inline void print_sweep(std::string_view name, const allocation_sweep& swept) {
    std::printf(
      "%.*s: %llu allocation points, %llu rounds, %llu with a failure\n",
      static_cast<int>(name.size()),
      name.data(),
      static_cast<unsigned long long>(swept.points),
      static_cast<unsigned long long>(swept.rounds),
      static_cast<unsigned long long>(swept.failed));
    if (swept.chosen.size() != swept.points) {
        std::printf(
          "  KWAQUE_SWEEP_OFFSET=%llu fails points",
          static_cast<unsigned long long>(swept.offset));
        for (const auto at : swept.chosen)
            std::printf(" %llu", static_cast<unsigned long long>(at));
        if (swept.divided != 0)
            std::printf(
              " (the second phase from %llu)",
              static_cast<unsigned long long>(swept.divided));
        std::printf("\n");
    }
    std::fflush(stdout);
}

} // namespace kwaque::runtime::testing
